// registry-cleaner-viewer: a focused UI for the registry-cleaner CronJob.
//
//	GET  /            single-page UI (embedded index.html)
//	GET  /api/state   JSON: registry inventory snapshot + last run + CronJob config
//	GET  /api/repo    JSON: one repo's manifests (drill-down)
//	POST /api/rescan  kick the background scanner now
//	POST /run?dryRun= create a Job from the cleaner CronJob (preview or live)
//	GET  /healthz
//
// The inventory is computed by walking the registry HTTP API exactly the way
// scripts/clean.sh does (catalog -> tags -> manifest digests -> image "created"
// timestamp), so the table doubles as an always-on dry-run preview of what the
// next run would prune. That walk is far too slow to do inside a request — a
// registry on network storage answers in seconds, so a few hundred requests add
// up to minutes — so it runs as a background pass that publishes each repo as
// it lands, and requests only read the resulting snapshot. Manifest facts are
// cached by digest (immutable), which makes every pass after the first much
// cheaper. Job status/logs and "run now" talk to the Kubernetes API
// directly with the in-cluster ServiceAccount token — no kubectl, so the image
// stays a single static binary. The viewer holds no state of its own; auth is
// enforced in front by a Traefik OIDC middleware on the Ingress.
package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "embed"
)

//go:embed index.html
var indexHTML []byte

// dryRunLabel records on a manually-created Job whether it was a preview, so a
// run can be labelled correctly before its pod has logged anything.
const dryRunLabel = "registry-cleaner.oglimmer.com/dry-run"

var (
	registryURL  = strings.TrimRight(envOr("REGISTRY_URL", "http://localhost:5000"), "/")
	registryUser = os.Getenv("REGISTRY_USER")
	registryPass = os.Getenv("REGISTRY_PASSWORD")
	insecure     = envOr("INSECURE", "false") == "true"
	pageSize     = envOr("PAGE_SIZE", "1000")
	namespace    = envOr("NAMESPACE", "default")
	cronjobName  = envOr("CRONJOB_NAME", "registry-cleaner")

	// ConfigMap holding the runtime-editable retention policy. It is the same
	// ConfigMap the cleaner Job reads via envFrom, so what the UI saves here is
	// exactly what the next run enforces.
	policyConfigMap = envOr("POLICY_CONFIGMAP", cronjobName+"-policy")

	// Scanner tuning. A registry on slow storage answers a single request in
	// seconds, so a full walk takes minutes — far longer than a browser will
	// wait. The scan therefore runs in the background and publishes results as
	// they land; HTTP handlers only ever read the snapshot.
	scanInterval = time.Duration(atoiOr("SCAN_INTERVAL_SECONDS", 300)) * time.Second
	scanDeadline = time.Duration(atoiOr("SCAN_TIMEOUT_SECONDS", 900)) * time.Second
	scanWorkers  = atoiOr("SCAN_CONCURRENCY", 8)
	tagWorkers   = atoiOr("TAG_CONCURRENCY", 4)

	// Per-request ceiling. This has to clear the registry's *worst* single
	// response, not its typical one: a busy /v2/_catalog on network storage has
	// been seen taking over 30s, and a timeout here fails the whole pass.
	requestTimeout = time.Duration(atoiOr("REQUEST_TIMEOUT_SECONDS", 120)) * time.Second

	// How soon to retry after a pass died at the catalog, instead of waiting out
	// the full interval with nothing to show.
	retryInterval = time.Duration(atoiOr("RETRY_INTERVAL_SECONDS", 30)) * time.Second

	// regInflight caps concurrent registry requests globally, so nesting
	// repo-level and tag-level parallelism can never stampede the registry.
	regInflight = make(chan struct{}, atoiOr("REGISTRY_CONCURRENCY", 16))
)

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func atoiOr(key string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(key)); err == nil && v > 0 {
		return v
	}
	return def
}

// ---- retention policy ---------------------------------------------------
//
// The policy is stored in a ConfigMap (policyConfigMap) that the cleaner Job
// also consumes via envFrom, so the viewer's preview and a real run always
// enforce the same rules. A manifest is "named" if any of its tags matches one
// of NamedPatterns (comma-separated shell globs); the two keep counts apply to
// the named and unnamed classes independently. Empty NamedPatterns means every
// manifest is unnamed, so KeepUnnamed=1 reproduces the legacy keep-newest rule.

type policy struct {
	KeepNamed     int    `json:"keepNamed"`
	KeepUnnamed   int    `json:"keepUnnamed"`
	NamedPatterns string `json:"namedPatterns"` // comma-separated globs
}

var (
	policyMu  sync.RWMutex
	curPolicy = defaultPolicy()
)

// defaultPolicy seeds from env (set by the chart) and is the fallback whenever
// the ConfigMap cannot be read — e.g. running outside a cluster.
func defaultPolicy() policy {
	return policy{
		KeepNamed:     atoiOr("KEEP_NAMED", 10),
		KeepUnnamed:   atoiOr("KEEP_UNNAMED", 1),
		NamedPatterns: os.Getenv("NAMED_TAG_PATTERNS"),
	}
}

func getPolicy() policy {
	policyMu.RLock()
	defer policyMu.RUnlock()
	return curPolicy
}

func setPolicy(p policy) {
	policyMu.Lock()
	curPolicy = p
	policyMu.Unlock()
}

// parseKeep reads a keep-count from the ConfigMap, allowing 0 (prune the whole
// class) but never a negative or non-numeric value, which falls back to def.
func parseKeep(s string, def int) int {
	if v, err := strconv.Atoi(strings.TrimSpace(s)); err == nil && v >= 0 {
		return v
	}
	return def
}

// loadPolicyFromCluster reads the policy ConfigMap. Missing keys keep their
// env-seeded defaults, so a partially-populated ConfigMap still works.
func loadPolicyFromCluster() (policy, bool) {
	if !inCluster() || policyConfigMap == "" {
		return policy{}, false
	}
	b, code, err := k8sDo(http.MethodGet, "/api/v1/namespaces/"+namespace+"/configmaps/"+policyConfigMap, nil)
	if err != nil || code != http.StatusOK {
		return policy{}, false
	}
	var cm struct {
		Data map[string]string `json:"data"`
	}
	if json.Unmarshal(b, &cm) != nil {
		return policy{}, false
	}
	p := defaultPolicy()
	if v, ok := cm.Data["KEEP_NAMED"]; ok {
		p.KeepNamed = parseKeep(v, p.KeepNamed)
	}
	if v, ok := cm.Data["KEEP_UNNAMED"]; ok {
		p.KeepUnnamed = parseKeep(v, p.KeepUnnamed)
	}
	if v, ok := cm.Data["NAMED_TAG_PATTERNS"]; ok {
		p.NamedPatterns = v
	}
	return p, true
}

// refreshPolicy pulls the latest stored policy into curPolicy. Called before
// each scan pass so the preview reflects edits made since the last one.
func refreshPolicy() {
	if p, ok := loadPolicyFromCluster(); ok {
		setPolicy(p)
	}
}

// savePolicy writes the policy back to the ConfigMap with a merge patch, so only
// our three keys are touched and anything else in the ConfigMap is left alone.
func savePolicy(p policy) error {
	if !inCluster() || policyConfigMap == "" {
		return errors.New("policy storage unavailable: viewer is not running in a cluster")
	}
	patch, err := json.Marshal(map[string]any{
		"data": map[string]string{
			"KEEP_NAMED":         strconv.Itoa(p.KeepNamed),
			"KEEP_UNNAMED":       strconv.Itoa(p.KeepUnnamed),
			"NAMED_TAG_PATTERNS": p.NamedPatterns,
		},
	})
	if err != nil {
		return err
	}
	b, code, err := k8sDoCT(http.MethodPatch,
		"/api/v1/namespaces/"+namespace+"/configmaps/"+policyConfigMap,
		patch, "application/merge-patch+json")
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return fmt.Errorf("HTTP %d: %s", code, strings.TrimSpace(string(b)))
	}
	return nil
}

// namedPatternList splits and trims the comma-separated pattern string.
func namedPatternList(patterns string) []string {
	var out []string
	for _, p := range strings.Split(patterns, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// tagIsNamed reports whether tag matches any glob in patterns. path.Match
// implements the same *, ?, [..] globbing sh's `case` uses, so the viewer and
// clean.sh classify tags identically.
func tagIsNamed(tag, patterns string) bool {
	for _, p := range namedPatternList(patterns) {
		if ok, err := path.Match(p, tag); err == nil && ok {
			return true
		}
	}
	return false
}

// manifestIsNamed is true if any of a manifest's tags is named.
func manifestIsNamed(tags []string, patterns string) bool {
	for _, t := range tags {
		if tagIsNamed(t, patterns) {
			return true
		}
	}
	return false
}

// mf is one manifest reduced to what retention needs: its digest and creation
// time (has=false when the registry gave no usable timestamp).
type mf struct {
	digest  string
	created time.Time
	has     bool
}

// selectKeep returns the set of digests to keep from one class, keeping the
// newest `keep`. It mirrors class_prune in clean.sh: when the class has more
// than `keep` manifests but none has a timestamp, it keeps them all (skipped)
// rather than guess which is newest. keep==0 prunes the whole class outright.
func selectKeep(items []mf, keep int) (kept map[string]bool, skipped bool) {
	kept = make(map[string]bool, len(items))
	if len(items) <= keep {
		for _, it := range items {
			kept[it.digest] = true
		}
		return kept, false
	}
	if keep > 0 {
		anyTime := false
		for _, it := range items {
			if it.has {
				anyTime = true
				break
			}
		}
		if !anyTime {
			for _, it := range items {
				kept[it.digest] = true
			}
			return kept, true
		}
	}
	// Newest first: timestamped manifests ahead of untimestamped ones, then by
	// created descending — the same order clean.sh's `sort -k2 -r` produces.
	sort.SliceStable(items, func(i, j int) bool {
		if items[i].has != items[j].has {
			return items[i].has
		}
		return items[i].created.After(items[j].created)
	})
	for i := 0; i < keep && i < len(items); i++ {
		kept[items[i].digest] = true
	}
	return kept, false
}

// The four manifest media types the registry may answer with.
const acceptManifests = "application/vnd.docker.distribution.manifest.v2+json, " +
	"application/vnd.docker.distribution.manifest.list.v2+json, " +
	"application/vnd.oci.image.manifest.v1+json, " +
	"application/vnd.oci.image.index.v1+json"

var httpClient = &http.Client{
	Timeout: requestTimeout,
	Transport: &http.Transport{
		TLSClientConfig:     &tls.Config{InsecureSkipVerify: insecure},
		MaxIdleConnsPerHost: 16,
	},
}

// regReply is one buffered registry response. Bodies here are small JSON
// documents (catalog, tag list, manifest, config blob), so reading them fully
// costs nothing and lets the in-flight slot be released before the caller does
// anything else — in particular before it issues a nested request. Holding a
// slot across a nested call would deadlock as soon as every slot is held by a
// goroutine waiting for one.
type regReply struct {
	status int
	header http.Header
	body   []byte
}

func regDo(ctx context.Context, method, path string) (regReply, error) {
	req, err := http.NewRequestWithContext(ctx, method, registryURL+path, nil)
	if err != nil {
		return regReply{}, err
	}
	req.Header.Set("Accept", acceptManifests)
	if registryUser != "" {
		req.SetBasicAuth(registryUser, registryPass)
	}

	select {
	case regInflight <- struct{}{}:
	case <-ctx.Done():
		return regReply{}, ctx.Err()
	}
	defer func() { <-regInflight }()

	resp, err := httpClient.Do(req)
	if err != nil {
		return regReply{}, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return regReply{}, err
	}
	return regReply{status: resp.StatusCode, header: resp.Header, body: body}, nil
}

// regJSON does a GET and decodes the body into v.
func regJSON(ctx context.Context, path string, v any) error {
	rep, err := regDo(ctx, http.MethodGet, path)
	if err != nil {
		return err
	}
	if rep.status != http.StatusOK {
		return fmt.Errorf("GET %s: HTTP %d", path, rep.status)
	}
	return json.Unmarshal(rep.body, v)
}

// ---- registry inventory -------------------------------------------------

type repoInfo struct {
	Name          string `json:"name"`
	Tags          int    `json:"tags"`
	Manifests     int    `json:"manifests"`     // unique manifest digests
	Newest        string `json:"newest"`        // RFC3339 of newest image "created", or ""
	Prunable      int    `json:"prunable"`      // manifests the next run would delete
	PrunableBytes int64  `json:"prunableBytes"` // summed size of those manifests (estimate)
	Warning       string `json:"warning"`       // set when the repo would be skipped
	Pending       bool   `json:"pending"`       // in the catalog, not scanned yet
}

type inventory struct {
	Repos         []repoInfo `json:"repos"`
	RepoCount     int        `json:"repoCount"`
	Manifests     int        `json:"manifests"`
	TagCount      int        `json:"tags"`
	Prunable      int        `json:"prunable"`
	PrunableBytes int64      `json:"prunableBytes"`
	Scanning      bool       `json:"scanning"` // a pass is running right now
	Scanned       int        `json:"scanned"`  // repos with data
	Pending       int        `json:"pending"`  // repos still waiting for a first scan
	UpdatedAt     string     `json:"updatedAt"`
	Notice        string     `json:"notice"` // non-fatal (e.g. pass timed out)
	Error         string     `json:"error"`  // fatal: registry unreachable
	TookMs        int64      `json:"tookMs"`
}

// manifestFacts is what one manifest inspection yields. Size is the summed
// config+layers size (of the first platform for a multi-arch index).
type manifestFacts struct {
	Created   time.Time
	Size      int64
	MultiArch bool
	HasTime   bool
}

// A manifest's content is immutable for a given digest, so its facts are cached
// for the process lifetime. After the first pass a rescan costs only the
// catalog, one tags/list per repo and one HEAD per tag — roughly a third of the
// requests, which matters a lot when each one takes seconds.
var (
	factsMu    sync.RWMutex
	factsCache = map[string]manifestFacts{}
)

func inspectCached(ctx context.Context, repo, digest string) manifestFacts {
	key := repo + "@" + digest
	factsMu.RLock()
	f, ok := factsCache[key]
	factsMu.RUnlock()
	if ok {
		return f
	}
	f = inspectManifest(ctx, repo, digest)
	if f.HasTime || f.Size > 0 { // never cache a failed lookup
		factsMu.Lock()
		factsCache[key] = f
		factsMu.Unlock()
	}
	return f
}

// parallelFor runs fn(0..n-1) across at most `workers` goroutines, stopping
// early if ctx is cancelled.
func parallelFor(ctx context.Context, n, workers int, fn func(i int)) {
	if n <= 0 {
		return
	}
	if workers < 1 {
		workers = 1
	}
	if workers > n {
		workers = n
	}
	var next int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(atomic.AddInt64(&next, 1)) - 1
				if i >= n || ctx.Err() != nil {
					return
				}
				fn(i)
			}
		}()
	}
	wg.Wait()
}

func catalog(ctx context.Context) ([]string, error) {
	var out struct {
		Repositories []string `json:"repositories"`
	}
	if err := regJSON(ctx, "/v2/_catalog?n="+pageSize, &out); err != nil {
		return nil, err
	}
	sort.Strings(out.Repositories)
	return out.Repositories, nil
}

// catalogWithRetry retries the catalog before giving up on a whole pass. It is
// the single request that can fail everything, and it is also the slowest and
// most erratic one the registry serves.
func catalogWithRetry(ctx context.Context, attempts int) ([]string, error) {
	var err error
	for i := 0; i < attempts; i++ {
		if i > 0 {
			select {
			case <-time.After(time.Duration(i) * 5 * time.Second):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		var repos []string
		if repos, err = catalog(ctx); err == nil {
			return repos, nil
		}
		log.Printf("scan: catalog attempt %d/%d failed: %v", i+1, attempts, err)
	}
	return nil, err
}

func repoTags(ctx context.Context, repo string) ([]string, error) {
	var out struct {
		Tags []string `json:"tags"`
	}
	err := regJSON(ctx, "/v2/"+repo+"/tags/list?n="+pageSize, &out)
	return out.Tags, err
}

// manifestDigest resolves a tag to the manifest digest the registry reports in
// the Docker-Content-Digest header (matches `reg_head` in clean.sh).
func manifestDigest(ctx context.Context, repo, tag string) string {
	rep, err := regDo(ctx, http.MethodHead, "/v2/"+repo+"/manifests/"+tag)
	if err != nil {
		return ""
	}
	return rep.header.Get("Docker-Content-Digest")
}

// inspectManifest reads a manifest's image "created" timestamp and total size
// for a repo + reference, descending into the first sub-manifest for
// manifest-lists / OCI indexes. Size is always computed when available; HasTime
// says whether a usable "created" was found.
func inspectManifest(ctx context.Context, repo, ref string) manifestFacts {
	rep, err := regDo(ctx, http.MethodGet, "/v2/"+repo+"/manifests/"+ref)
	if err != nil || rep.status != http.StatusOK {
		return manifestFacts{}
	}
	var m struct {
		MediaType string `json:"mediaType"`
		Config    struct {
			Digest string `json:"digest"`
			Size   int64  `json:"size"`
		} `json:"config"`
		Layers []struct {
			Size int64 `json:"size"`
		} `json:"layers"`
		Manifests []struct {
			Digest string `json:"digest"`
		} `json:"manifests"`
	}
	if err := json.Unmarshal(rep.body, &m); err != nil {
		return manifestFacts{}
	}
	if strings.Contains(m.MediaType, "manifest.list") || strings.Contains(m.MediaType, "image.index") {
		if len(m.Manifests) == 0 {
			return manifestFacts{}
		}
		f := inspectManifest(ctx, repo, m.Manifests[0].Digest)
		f.MultiArch = true
		return f
	}
	f := manifestFacts{Size: m.Config.Size}
	for _, l := range m.Layers {
		f.Size += l.Size
	}
	if m.Config.Digest != "" {
		var cfg struct {
			Created time.Time `json:"created"`
		}
		if regJSON(ctx, "/v2/"+repo+"/blobs/"+m.Config.Digest, &cfg) == nil && !cfg.Created.IsZero() {
			f.Created, f.HasTime = cfg.Created, true
		}
	}
	return f
}

// newestDigest returns the digest with the newest known "created", and whether
// any manifest had a usable timestamp — the clean.sh keep/skip decision.
func newestDigest(facts map[string]manifestFacts) (keep string, any bool) {
	var newest time.Time
	for dg, f := range facts {
		if f.HasTime && (!any || f.Created.After(newest)) {
			newest, keep, any = f.Created, dg, true
		}
	}
	return keep, any
}

// ---- per-repo scan ------------------------------------------------------

type manifestDetail struct {
	Digest    string   `json:"digest"`
	Tags      []string `json:"tags"`
	Created   string   `json:"created"` // RFC3339, or ""
	Size      int64    `json:"size"`
	MultiArch bool     `json:"multiArch"`
	Named     bool     `json:"named"` // carries a tag matching the named patterns
	Keep      bool     `json:"keep"`  // kept by the next run under the current policy
}

type repoDetail struct {
	Name          string           `json:"name"`
	Manifests     []manifestDetail `json:"manifests"`
	Prunable      int              `json:"prunable"`
	PrunableBytes int64            `json:"prunableBytes"`
	Warning       string           `json:"warning"`
	Error         string           `json:"error"`
}

// scanRepoFull resolves every manifest in one repo — its tags, created time,
// size, and whether the next run keeps or prunes it. It is the single source of
// truth for both the inventory row and the drill-down, so the two can never
// disagree, and mirrors the per-repo decision in clean.sh.
func scanRepoFull(ctx context.Context, repo string) (repoDetail, repoInfo) {
	d := repoDetail{Name: repo, Manifests: []manifestDetail{}}
	info := repoInfo{Name: repo}

	tags, err := repoTags(ctx, repo)
	if err != nil {
		d.Error = err.Error()
		info.Warning = "tags unavailable"
		return d, info
	}
	info.Tags = len(tags)

	// Resolve tag -> digest in parallel. One HEAD per tag is the bulk of a
	// rescan once manifest facts are cached, so doing it serially would make a
	// repo with many tags take minutes on its own.
	digests := make([]string, len(tags))
	parallelFor(ctx, len(tags), tagWorkers, func(i int) {
		digests[i] = manifestDigest(ctx, repo, tags[i])
	})

	byDigest := map[string]*manifestDetail{}
	var order []string
	for i, dg := range digests {
		if dg == "" {
			continue
		}
		md, ok := byDigest[dg]
		if !ok {
			md = &manifestDetail{Digest: dg}
			byDigest[dg] = md
			order = append(order, dg)
		}
		md.Tags = append(md.Tags, tags[i])
	}

	// Inspect each unique manifest once, by digest so the result is cacheable.
	got := make([]manifestFacts, len(order))
	parallelFor(ctx, len(order), tagWorkers, func(i int) {
		got[i] = inspectCached(ctx, repo, order[i])
	})
	pol := getPolicy()
	facts := make(map[string]manifestFacts, len(order))
	for i, dg := range order {
		facts[dg] = got[i]
		byDigest[dg].Size = got[i].Size
		byDigest[dg].MultiArch = got[i].MultiArch
		byDigest[dg].Named = manifestIsNamed(byDigest[dg].Tags, pol.NamedPatterns)
		if got[i].HasTime {
			byDigest[dg].Created = got[i].Created.UTC().Format(time.RFC3339)
		}
		d.Manifests = append(d.Manifests, *byDigest[dg])
	}
	info.Manifests = len(order)

	// Classify each manifest, then decide keep/prune within each class the same
	// way clean.sh does. "Newest image" for the row is still the newest overall.
	var named, unnamed []mf
	for _, dg := range order {
		m := mf{digest: dg, created: facts[dg].Created, has: facts[dg].HasTime}
		if byDigest[dg].Named {
			named = append(named, m)
		} else {
			unnamed = append(unnamed, m)
		}
	}
	keepNamed, skipNamed := selectKeep(named, pol.KeepNamed)
	keepUnnamed, skipUnnamed := selectKeep(unnamed, pol.KeepUnnamed)
	if newest, any := newestDigest(facts); any {
		info.Newest = facts[newest].Created.UTC().Format(time.RFC3339)
	}
	for i := range d.Manifests {
		if keepNamed[d.Manifests[i].Digest] || keepUnnamed[d.Manifests[i].Digest] {
			d.Manifests[i].Keep = true
		} else {
			d.Prunable++
			d.PrunableBytes += d.Manifests[i].Size
		}
	}
	info.Prunable, info.PrunableBytes = d.Prunable, d.PrunableBytes
	// A class kept intact only because it had no timestamps is surfaced the same
	// way clean.sh warns — the manifests are kept, not silently ignored.
	switch {
	case skipNamed && skipUnnamed:
		d.Warning = "no image timestamps — kept, not pruned"
	case skipNamed:
		d.Warning = "named manifests have no timestamp — kept"
	case skipUnnamed:
		d.Warning = "unnamed manifests have no timestamp — kept"
	}
	info.Warning = d.Warning
	// Kept manifests first, then newest-created first (unknowns last).
	sort.SliceStable(d.Manifests, func(i, j int) bool {
		if d.Manifests[i].Keep != d.Manifests[j].Keep {
			return d.Manifests[i].Keep
		}
		return d.Manifests[i].Created > d.Manifests[j].Created
	})
	return d, info
}

// ---- snapshot store + background scanner --------------------------------
//
// A full walk of a registry on slow storage takes minutes, so it cannot happen
// inside a request: the browser would time out and every partially-scanned repo
// would look broken. Instead one background pass walks the catalog and
// publishes each repo as it finishes; handlers only ever read the snapshot and
// answer instantly.

type repoState struct {
	info   repoInfo
	detail repoDetail
}

var (
	storeMu    sync.RWMutex
	repoOrder  []string // catalog order — the source of truth for what exists
	repoSet    = map[string]bool{}
	repoStates = map[string]*repoState{}
	scanErr    string // registry unreachable
	scanNotice string // non-fatal, e.g. the pass ran out of time
	scanning   bool
	lastPassAt time.Time
	lastPassMs int64

	rescan = make(chan struct{}, 1)
)

// snapshotInventory builds the inventory from whatever has been scanned so far.
// Repos in the catalog but not yet scanned are reported as pending rather than
// omitted, so the table never silently hides a repository.
func snapshotInventory() inventory {
	storeMu.RLock()
	defer storeMu.RUnlock()

	inv := inventory{
		Repos:    make([]repoInfo, 0, len(repoOrder)),
		Error:    scanErr,
		Notice:   scanNotice,
		Scanning: scanning,
		TookMs:   lastPassMs,
	}
	if !lastPassAt.IsZero() {
		inv.UpdatedAt = lastPassAt.UTC().Format(time.RFC3339)
	}
	for _, name := range repoOrder {
		st, ok := repoStates[name]
		if !ok {
			inv.Repos = append(inv.Repos, repoInfo{Name: name, Pending: true})
			inv.Pending++
			continue
		}
		inv.Repos = append(inv.Repos, st.info)
		inv.Scanned++
		inv.Manifests += st.info.Manifests
		inv.TagCount += st.info.Tags
		inv.Prunable += st.info.Prunable
		inv.PrunableBytes += st.info.PrunableBytes
	}
	inv.RepoCount = len(repoOrder)

	// Most-prunable first — that is where the disk savings are. Not-yet-scanned
	// repos sort last so rows don't jump around as the pass fills them in.
	sort.SliceStable(inv.Repos, func(i, j int) bool {
		a, b := inv.Repos[i], inv.Repos[j]
		if a.Pending != b.Pending {
			return !a.Pending
		}
		if a.Prunable != b.Prunable {
			return a.Prunable > b.Prunable
		}
		return a.Name < b.Name
	})
	return inv
}

func scannerLoop() {
	for {
		wait := scanInterval
		if !runScanPass() {
			wait = retryInterval // nothing to show — come back sooner
		}
		select {
		case <-time.After(wait):
		case <-rescan:
		}
	}
}

// runScanPass reports whether it got as far as walking the catalog.
func runScanPass() bool {
	ctx, cancel := context.WithTimeout(context.Background(), scanDeadline)
	defer cancel()
	start := time.Now()

	// Pick up any policy edits made since the last pass so the preview matches
	// what a run started now would actually prune.
	refreshPolicy()

	repos, err := catalogWithRetry(ctx, 3)
	if err != nil {
		storeMu.Lock()
		scanErr, scanning = err.Error(), false
		storeMu.Unlock()
		log.Printf("scan: catalog failed: %v", err)
		return false
	}

	storeMu.Lock()
	scanErr, scanNotice, scanning = "", "", true
	repoOrder = repos
	repoSet = make(map[string]bool, len(repos))
	for _, r := range repos {
		repoSet[r] = true
	}
	for name := range repoStates { // drop repos that disappeared from the catalog
		if !repoSet[name] {
			delete(repoStates, name)
		}
	}
	storeMu.Unlock()

	parallelFor(ctx, len(repos), scanWorkers, func(i int) {
		d, info := scanRepoFull(ctx, repos[i])
		if ctx.Err() != nil {
			return // aborted mid-repo: keep the previous result rather than a partial one
		}
		storeMu.Lock()
		repoStates[repos[i]] = &repoState{info: info, detail: d}
		storeMu.Unlock()
	})

	took := time.Since(start)
	storeMu.Lock()
	scanning, lastPassMs = false, took.Milliseconds()
	if ctx.Err() == nil {
		lastPassAt = time.Now()
	} else {
		scanNotice = "scan ran out of time after " + scanDeadline.String() + "; some repos may be stale"
	}
	storeMu.Unlock()
	log.Printf("scan: %d repos in %s (err=%v)", len(repos), took.Round(time.Millisecond), ctx.Err())
	return true
}

// repoDetailFor serves the drill-down from the snapshot. A repo the scanner has
// not reached yet is scanned on demand so expanding it still works during the
// first pass.
func repoDetailFor(ctx context.Context, name string) (repoDetail, bool) {
	storeMu.RLock()
	st, have := repoStates[name]
	known := repoSet[name]
	storeMu.RUnlock()

	if have {
		return st.detail, true
	}
	if !known {
		return repoDetail{}, false
	}
	d, info := scanRepoFull(ctx, name)
	if ctx.Err() == nil {
		storeMu.Lock()
		repoStates[name] = &repoState{info: info, detail: d}
		storeMu.Unlock()
	}
	return d, true
}

// ---- Kubernetes API (in-cluster, no kubectl) ----------------------------

const saDir = "/var/run/secrets/kubernetes.io/serviceaccount"

var (
	k8sAPIHost = os.Getenv("KUBERNETES_SERVICE_HOST")
	k8sAPIPort = envOr("KUBERNETES_SERVICE_PORT", "443")
	k8sHTTP    = buildK8sClient()
)

// buildK8sClient trusts the cluster CA. Returns nil when the CA is absent
// (i.e. not running in a pod), which flips the viewer into "no cluster" mode.
func buildK8sClient() *http.Client {
	ca, err := os.ReadFile(saDir + "/ca.crt")
	if err != nil {
		return nil
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil
	}
	return &http.Client{
		Timeout:   15 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}},
	}
}

func inCluster() bool { return k8sAPIHost != "" && k8sHTTP != nil }

// k8sDo issues an authenticated request with a plain JSON body. The token is
// read per call so rotated (bound) ServiceAccount tokens are always current.
func k8sDo(method, path string, body []byte) ([]byte, int, error) {
	return k8sDoCT(method, path, body, "application/json")
}

// k8sDoCT is k8sDo with an explicit request Content-Type, so a PATCH can send
// application/merge-patch+json instead of plain JSON.
func k8sDoCT(method, path string, body []byte, contentType string) ([]byte, int, error) {
	if !inCluster() {
		return nil, 0, fmt.Errorf("not running in cluster")
	}
	token, err := os.ReadFile(saDir + "/token")
	if err != nil {
		return nil, 0, err
	}
	var r io.Reader
	if body != nil {
		r = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, "https://"+k8sAPIHost+":"+k8sAPIPort+path, r)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := k8sHTTP.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return b, resp.StatusCode, nil
}

type lastRun struct {
	Found   bool   `json:"found"`
	Job     string `json:"job"`
	Status  string `json:"status"`  // running | succeeded | failed | pending
	Started string `json:"started"` // RFC3339
	DryRun  *bool  `json:"dryRun"`  // from the Job label, then the log; nil if unknown
	Deleted *int   `json:"deleted"` // manifests deleted, nil if unknown
	GC      string `json:"gc"`      // done | disabled | pending | error | ""
	Log     string `json:"log"`
}

// latestJob returns the newest Job whose name starts with the CronJob name.
// dryRun is nil unless the Job carries the viewer's dry-run label — scheduled
// runs do not, and are always live.
func latestJob() (name, status, started string, dryRun *bool) {
	b, code, err := k8sDo(http.MethodGet, "/apis/batch/v1/namespaces/"+namespace+"/jobs", nil)
	if err != nil || code != http.StatusOK {
		return "", "", "", nil
	}
	var list struct {
		Items []struct {
			Metadata struct {
				Name              string            `json:"name"`
				CreationTimestamp time.Time         `json:"creationTimestamp"`
				Labels            map[string]string `json:"labels"`
			} `json:"metadata"`
			Status struct {
				Active    int        `json:"active"`
				Succeeded int        `json:"succeeded"`
				Failed    int        `json:"failed"`
				StartTime *time.Time `json:"startTime"`
			} `json:"status"`
		} `json:"items"`
	}
	if json.Unmarshal(b, &list) != nil {
		return "", "", "", nil
	}
	newest := -1
	for i, it := range list.Items {
		if !strings.HasPrefix(it.Metadata.Name, cronjobName) {
			continue
		}
		if newest == -1 || it.Metadata.CreationTimestamp.After(list.Items[newest].Metadata.CreationTimestamp) {
			newest = i
		}
	}
	if newest == -1 {
		return "", "", "", nil
	}
	j := list.Items[newest]
	switch {
	case j.Status.Active > 0:
		status = "running"
	case j.Status.Failed > 0:
		status = "failed"
	case j.Status.Succeeded > 0:
		status = "succeeded"
	default:
		status = "pending"
	}
	if j.Status.StartTime != nil {
		started = j.Status.StartTime.UTC().Format(time.RFC3339)
	} else {
		started = j.Metadata.CreationTimestamp.UTC().Format(time.RFC3339)
	}
	if v, ok := j.Metadata.Labels[dryRunLabel]; ok {
		b := v == "true"
		dryRun = &b
	}
	return j.Metadata.Name, status, started, dryRun
}

// podForJob returns the newest pod created by the given Job.
func podForJob(job string) string {
	q := url.Values{"labelSelector": {"job-name=" + job}}.Encode()
	b, code, err := k8sDo(http.MethodGet, "/api/v1/namespaces/"+namespace+"/pods?"+q, nil)
	if err != nil || code != http.StatusOK {
		return ""
	}
	var list struct {
		Items []struct {
			Metadata struct {
				Name              string    `json:"name"`
				CreationTimestamp time.Time `json:"creationTimestamp"`
			} `json:"metadata"`
		} `json:"items"`
	}
	if json.Unmarshal(b, &list) != nil {
		return ""
	}
	newest := -1
	for i := range list.Items {
		if newest == -1 || list.Items[i].Metadata.CreationTimestamp.After(list.Items[newest].Metadata.CreationTimestamp) {
			newest = i
		}
	}
	if newest == -1 {
		return ""
	}
	return list.Items[newest].Metadata.Name
}

func podLog(pod string) (string, error) {
	b, code, err := k8sDo(http.MethodGet,
		"/api/v1/namespaces/"+namespace+"/pods/"+pod+"/log?tailLines=4000", nil)
	if err != nil {
		return "", err
	}
	if code != http.StatusOK {
		return "", fmt.Errorf("HTTP %d: %s", code, strings.TrimSpace(string(b)))
	}
	return string(b), nil
}

var (
	reDryRun  = regexp.MustCompile(`dry-run=(true|false)`)
	reDeleted = regexp.MustCompile(`prune complete; (\d+) manifest`)
)

func lastRunState() lastRun {
	name, status, started, dryRun := latestJob()
	if name == "" {
		return lastRun{Found: false}
	}
	lr := lastRun{Found: true, Job: name, Status: status, Started: started, DryRun: dryRun}

	pod := podForJob(name)
	var logs string
	switch {
	case pod == "":
		lr.Log = "(no pod for this job yet)"
	default:
		l, err := podLog(pod)
		if err != nil {
			lr.Log = "could not read logs: " + err.Error()
		} else {
			logs = l
			lr.Log = strings.TrimRight(l, "\n")
		}
	}

	if m := reDryRun.FindStringSubmatch(logs); m != nil {
		b := m[1] == "true"
		lr.DryRun = &b
	}
	if m := reDeleted.FindStringSubmatch(logs); m != nil {
		if n, e := strconv.Atoi(m[1]); e == nil {
			lr.Deleted = &n
		}
	}
	switch {
	case strings.Contains(logs, "garbage-collect finished"):
		lr.GC = "done"
	case strings.Contains(logs, "gc disabled"):
		lr.GC = "disabled"
	case strings.Contains(logs, "ERROR gc") || (strings.Contains(logs, "garbage-collect") && status == "failed"):
		lr.GC = "error"
	case status == "running":
		lr.GC = "pending"
	}
	return lr
}

type cronjobState struct {
	Found        bool   `json:"found"`
	Schedule     string `json:"schedule"`
	Suspend      bool   `json:"suspend"`
	DryRun       *bool  `json:"dryRun"`
	LastSchedule string `json:"lastSchedule"`
}

// cronjobDoc is the shape of a CronJob we care about — reused for both reading
// its config and cloning its jobTemplate into a manual Job.
type cronjobDoc struct {
	Metadata struct {
		UID string `json:"uid"`
	} `json:"metadata"`
	Spec struct {
		Schedule    string `json:"schedule"`
		Suspend     *bool  `json:"suspend"`
		JobTemplate struct {
			Spec json.RawMessage `json:"spec"`
		} `json:"jobTemplate"`
	} `json:"spec"`
	Status struct {
		LastScheduleTime *time.Time `json:"lastScheduleTime"`
	} `json:"status"`
}

func getCronjob() (*cronjobDoc, error) {
	b, code, err := k8sDo(http.MethodGet,
		"/apis/batch/v1/namespaces/"+namespace+"/cronjobs/"+cronjobName, nil)
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d: %s", code, strings.TrimSpace(string(b)))
	}
	var cj cronjobDoc
	if err := json.Unmarshal(b, &cj); err != nil {
		return nil, err
	}
	return &cj, nil
}

func cronjobInfo() cronjobState {
	cj, err := getCronjob()
	if err != nil {
		return cronjobState{Found: false}
	}
	st := cronjobState{Found: true, Schedule: cj.Spec.Schedule}
	if cj.Spec.Suspend != nil {
		st.Suspend = *cj.Spec.Suspend
	}
	if cj.Status.LastScheduleTime != nil {
		st.LastSchedule = cj.Status.LastScheduleTime.UTC().Format(time.RFC3339)
	}
	// Surface the CronJob's DRY_RUN env. The chart now pins it to "false", so
	// this should always be false — the UI warns if it is not, which catches a
	// stale release still deployed in the old chart-wide dry-run mode.
	var full struct {
		Spec struct {
			JobTemplate struct {
				Spec struct {
					Template struct {
						Spec struct {
							Containers []struct {
								Env []struct {
									Name  string `json:"name"`
									Value string `json:"value"`
								} `json:"env"`
							} `json:"containers"`
						} `json:"spec"`
					} `json:"template"`
				} `json:"spec"`
			} `json:"jobTemplate"`
		} `json:"spec"`
	}
	if json.Unmarshal(cj.Spec.JobTemplate.Spec, &full.Spec.JobTemplate.Spec) == nil {
		for _, c := range full.Spec.JobTemplate.Spec.Template.Spec.Containers {
			for _, e := range c.Env {
				if e.Name == "DRY_RUN" {
					b := e.Value == "true"
					st.DryRun = &b
				}
			}
		}
	}
	return st
}

// withDryRun returns a copy of a jobTemplate spec with DRY_RUN forced to the
// given value on every container.
//
// The CronJob itself is always live, so this is the only thing standing between
// the viewer's "Dry run" button and a real deletion — it rewrites rather than
// appends, because a duplicate env name would leave the container's original
// value winning.
func withDryRun(specJSON json.RawMessage, dryRun bool) (json.RawMessage, error) {
	var spec map[string]any
	if err := json.Unmarshal(specJSON, &spec); err != nil {
		return nil, fmt.Errorf("parse jobTemplate spec: %w", err)
	}
	tmpl, _ := spec["template"].(map[string]any)
	if tmpl == nil {
		return nil, errors.New("jobTemplate has no pod template")
	}
	podSpec, _ := tmpl["spec"].(map[string]any)
	if podSpec == nil {
		return nil, errors.New("pod template has no spec")
	}
	containers, _ := podSpec["containers"].([]any)
	if len(containers) == 0 {
		return nil, errors.New("pod template has no containers")
	}

	want := strconv.FormatBool(dryRun)
	for _, c := range containers {
		cm, _ := c.(map[string]any)
		if cm == nil {
			return nil, errors.New("malformed container in pod template")
		}
		env, _ := cm["env"].([]any)
		found := false
		for _, e := range env {
			em, _ := e.(map[string]any)
			if em == nil || em["name"] != "DRY_RUN" {
				continue
			}
			// A leftover valueFrom would take precedence over value and
			// silently undo the override, so drop it.
			delete(em, "valueFrom")
			em["value"] = want
			found = true
		}
		if !found {
			env = append(env, map[string]any{"name": "DRY_RUN", "value": want})
		}
		cm["env"] = env
	}
	return json.Marshal(spec)
}

// createManualJob clones the CronJob's jobTemplate into a one-off Job, the same
// way `kubectl create job --from=cronjob/...` does, with DRY_RUN set to the
// mode the caller asked for.
func createManualJob(dryRun bool) (string, error) {
	cj, err := getCronjob()
	if err != nil {
		return "", fmt.Errorf("read cronjob: %w", err)
	}
	jobSpec, err := withDryRun(cj.Spec.JobTemplate.Spec, dryRun)
	if err != nil {
		return "", err
	}
	kind := "manual"
	if dryRun {
		kind = "manual-dry"
	}
	name := cronjobName + "-" + kind + "-" + time.Now().UTC().Format("20060102-150405")
	meta := map[string]any{
		"name":        name,
		"annotations": map[string]string{"cronjob.kubernetes.io/instantiate": "manual"},
		// The mode is also in the pod's first log line, but that only exists
		// once the pod runs. The label lets the UI label a run correctly from
		// the moment it is created.
		"labels": map[string]string{dryRunLabel: strconv.FormatBool(dryRun)},
	}
	if cj.Metadata.UID != "" {
		meta["ownerReferences"] = []map[string]any{{
			"apiVersion": "batch/v1", "kind": "CronJob",
			"name": cronjobName, "uid": cj.Metadata.UID,
		}}
	}
	payload, err := json.Marshal(map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata":   meta,
		"spec":       jobSpec,
	})
	if err != nil {
		return "", err
	}
	b, code, err := k8sDo(http.MethodPost, "/apis/batch/v1/namespaces/"+namespace+"/jobs", payload)
	if err != nil {
		return "", err
	}
	if code != http.StatusCreated && code != http.StatusOK {
		return "", fmt.Errorf("create job: HTTP %d: %s", code, strings.TrimSpace(string(b)))
	}
	return name, nil
}

// ---- HTTP handlers ------------------------------------------------------

type state struct {
	RegistryURL    string       `json:"registryURL"`
	Namespace      string       `json:"namespace"`
	Inventory      inventory    `json:"inventory"`
	LastRun        lastRun      `json:"lastRun"`
	CronJob        cronjobState `json:"cronjob"`
	Policy         policy       `json:"policy"`
	PolicyEditable bool         `json:"policyEditable"` // false = viewer can't persist edits
}

func handleState(w http.ResponseWriter, r *http.Request) {
	// The inventory comes from the background scanner, so this is only two
	// fast Kubernetes lookups — it always answers in well under a second.
	var s state
	s.RegistryURL = registryURL
	s.Namespace = namespace
	s.Inventory = snapshotInventory()
	s.Policy = getPolicy()
	s.PolicyEditable = inCluster() && policyConfigMap != ""
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); s.LastRun = lastRunState() }()
	go func() { defer wg.Done(); s.CronJob = cronjobInfo() }()
	wg.Wait()

	writeJSON(w, s)
}

// handleConfig serves and updates the retention policy. GET returns the current
// policy; PUT validates the body, writes it to the ConfigMap, and kicks a
// rescan so the inventory reflects the new rules immediately.
func handleConfig(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, getPolicy())
	case http.MethodPut:
		var in struct {
			KeepNamed     *int    `json:"keepNamed"`
			KeepUnnamed   *int    `json:"keepUnnamed"`
			NamedPatterns *string `json:"namedPatterns"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&in); err != nil {
			http.Error(w, "invalid JSON body: "+err.Error(), http.StatusBadRequest)
			return
		}
		// Start from the current policy so a partial update leaves the rest alone.
		p := getPolicy()
		if in.KeepNamed != nil {
			p.KeepNamed = *in.KeepNamed
		}
		if in.KeepUnnamed != nil {
			p.KeepUnnamed = *in.KeepUnnamed
		}
		if in.NamedPatterns != nil {
			p.NamedPatterns = strings.TrimSpace(*in.NamedPatterns)
		}
		if p.KeepNamed < 0 || p.KeepUnnamed < 0 {
			http.Error(w, "keep counts must be zero or greater", http.StatusBadRequest)
			return
		}
		if len(p.NamedPatterns) > 1024 {
			http.Error(w, "named patterns too long (max 1024 chars)", http.StatusBadRequest)
			return
		}
		// Reject a malformed glob now, with a clear message, rather than have it
		// silently never match at prune time.
		for _, pat := range namedPatternList(p.NamedPatterns) {
			if _, err := path.Match(pat, ""); err != nil {
				http.Error(w, "invalid pattern "+strconv.Quote(pat)+": "+err.Error(), http.StatusBadRequest)
				return
			}
		}
		if err := savePolicy(p); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		setPolicy(p)
		select { // reflect the change in the inventory without waiting for the interval
		case rescan <- struct{}{}:
		default:
		}
		writeJSON(w, p)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func handleRepo(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Query().Get("name")
	if name == "" {
		http.Error(w, "missing repo name", http.StatusBadRequest)
		return
	}
	// Names are only ever accepted if the catalog reported them, so nothing
	// caller-controlled reaches a registry URL.
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
	defer cancel()
	d, ok := repoDetailFor(ctx, name)
	if !ok {
		http.Error(w, "unknown repository", http.StatusNotFound)
		return
	}
	writeJSON(w, d)
}

// handleRescan kicks the background scanner without waiting for the interval.
func handleRescan(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	select {
	case rescan <- struct{}{}:
	default: // a pass is already queued or running
	}
	writeJSON(w, map[string]bool{"queued": true})
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	json.NewEncoder(w).Encode(v)
}

func handleRun(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	// Required, with no default: the two modes differ by whether images are
	// permanently deleted, so a caller that omits the parameter gets an error
	// rather than whichever behaviour we happened to pick.
	var dryRun bool
	switch r.URL.Query().Get("dryRun") {
	case "true":
		dryRun = true
	case "false":
		dryRun = false
	default:
		http.Error(w, "dryRun query parameter is required and must be 'true' or 'false'",
			http.StatusBadRequest)
		return
	}
	// With two buttons, overlapping runs are easy to start by accident, and a
	// live prune deleting manifests while another run's garbage-collect is
	// walking the same blobs can drop data the first run still needs. Refuse
	// instead of letting them interleave.
	if _, status, _, _ := latestJob(); status == "running" {
		http.Error(w, "a cleanup run is already in progress", http.StatusConflict)
		return
	}
	name, err := createManualJob(dryRun)
	if err != nil {
		// No "failed to start" prefix — the UI adds its own, and the body is
		// shown to the user verbatim.
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, map[string]any{"job": name, "dryRun": dryRun})
}

func handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write(indexHTML)
}

func main() {
	http.HandleFunc("/", handleIndex)
	http.HandleFunc("/api/state", handleState)
	http.HandleFunc("/api/repo", handleRepo)
	http.HandleFunc("/api/rescan", handleRescan)
	http.HandleFunc("/api/config", handleConfig)
	http.HandleFunc("/run", handleRun)
	http.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { fmt.Fprintln(w, "ok") })

	// Load the stored policy up front so the first /api/config and the first
	// scan pass already reflect what is persisted, not just the env defaults.
	refreshPolicy()

	go scannerLoop()

	addr := ":8080"
	log.Printf("registry-cleaner-viewer listening on %s (registry=%s ns=%s cronjob=%s inCluster=%t scanEvery=%s)",
		addr, registryURL, namespace, cronjobName, inCluster(), scanInterval)
	log.Fatal(http.ListenAndServe(addr, nil))
}
