// registry-cleaner-viewer: a focused UI for the registry-cleaner CronJob.
//
//	GET  /            single-page UI (embedded index.html)
//	GET  /api/state   JSON: live registry inventory + last run + CronJob config
//	POST /run         create a Job from the cleaner CronJob ("Run cleanup now")
//	GET  /healthz
//
// The inventory is computed by walking the registry HTTP API exactly the way
// scripts/clean.sh does (catalog -> tags -> manifest digests -> image "created"
// timestamp), so the table doubles as an always-on dry-run preview of what the
// next run would prune. Job status/logs and "run now" talk to the Kubernetes API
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
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "embed"
)

//go:embed index.html
var indexHTML []byte

var (
	registryURL  = strings.TrimRight(envOr("REGISTRY_URL", "http://localhost:5000"), "/")
	registryUser = os.Getenv("REGISTRY_USER")
	registryPass = os.Getenv("REGISTRY_PASSWORD")
	insecure     = envOr("INSECURE", "false") == "true"
	pageSize     = envOr("PAGE_SIZE", "10000")
	namespace    = envOr("NAMESPACE", "default")
	cronjobName  = envOr("CRONJOB_NAME", "registry-cleaner")
	scanTimeout  = time.Duration(atoiOr("SCAN_TIMEOUT_SECONDS", 25)) * time.Second
	scanWorkers  = atoiOr("SCAN_CONCURRENCY", 8)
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

// The four manifest media types the registry may answer with.
const acceptManifests = "application/vnd.docker.distribution.manifest.v2+json, " +
	"application/vnd.docker.distribution.manifest.list.v2+json, " +
	"application/vnd.oci.image.manifest.v1+json, " +
	"application/vnd.oci.image.index.v1+json"

var httpClient = &http.Client{
	Timeout: 20 * time.Second,
	Transport: &http.Transport{
		TLSClientConfig:     &tls.Config{InsecureSkipVerify: insecure},
		MaxIdleConnsPerHost: 16,
	},
}

func regRequest(ctx context.Context, method, path string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, registryURL+path, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", acceptManifests)
	if registryUser != "" {
		req.SetBasicAuth(registryUser, registryPass)
	}
	return httpClient.Do(req)
}

// regJSON does a GET and decodes the body into v.
func regJSON(ctx context.Context, path string, v any) error {
	resp, err := regRequest(ctx, http.MethodGet, path)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: %s", path, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(v)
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
}

type inventory struct {
	Repos         []repoInfo `json:"repos"`
	RepoCount     int        `json:"repoCount"`
	Manifests     int        `json:"manifests"`
	TagCount      int        `json:"tags"`
	Prunable      int        `json:"prunable"`
	PrunableBytes int64      `json:"prunableBytes"`
	Partial       bool       `json:"partial"` // scan hit the timeout
	Error         string     `json:"error"`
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

func catalog(ctx context.Context) ([]string, error) {
	var out struct {
		Repositories []string `json:"repositories"`
	}
	err := regJSON(ctx, "/v2/_catalog?n="+pageSize, &out)
	sort.Strings(out.Repositories)
	return out.Repositories, err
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
	resp, err := regRequest(ctx, http.MethodHead, "/v2/"+repo+"/manifests/"+tag)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	return resp.Header.Get("Docker-Content-Digest")
}

// inspectManifest reads a manifest's image "created" timestamp and total size
// for a repo + reference, descending into the first sub-manifest for
// manifest-lists / OCI indexes. Size is always computed when available; HasTime
// says whether a usable "created" was found.
func inspectManifest(ctx context.Context, repo, ref string) manifestFacts {
	resp, err := regRequest(ctx, http.MethodGet, "/v2/"+repo+"/manifests/"+ref)
	if err != nil {
		return manifestFacts{}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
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
	if err := json.NewDecoder(resp.Body).Decode(&m); err != nil {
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

// scanRepo mirrors the per-repo decision in clean.sh: collapse tags to unique
// manifests, find the newest by image "created", and count/size how many the
// next run would delete.
func scanRepo(ctx context.Context, repo string) repoInfo {
	info := repoInfo{Name: repo}
	tags, err := repoTags(ctx, repo)
	if err != nil {
		info.Warning = "tags unavailable"
		return info
	}
	info.Tags = len(tags)

	facts := map[string]manifestFacts{}
	for _, tag := range tags {
		dgst := manifestDigest(ctx, repo, tag)
		if dgst == "" {
			continue
		}
		if _, ok := facts[dgst]; !ok {
			facts[dgst] = inspectManifest(ctx, repo, tag)
		}
	}

	info.Manifests = len(facts)
	if info.Manifests <= 1 {
		return info // nothing to prune
	}
	keep, any := newestDigest(facts)
	if !any {
		// No timestamp anywhere: clean.sh skips the whole repo rather than guess.
		info.Warning = "no image timestamp — skipped"
		return info
	}
	info.Newest = facts[keep].Created.UTC().Format(time.RFC3339)
	info.Prunable = info.Manifests - 1
	for dg, f := range facts {
		if dg != keep {
			info.PrunableBytes += f.Size
		}
	}
	return info
}

// ---- per-repo drill-down ------------------------------------------------

type manifestDetail struct {
	Digest    string   `json:"digest"`
	Tags      []string `json:"tags"`
	Created   string   `json:"created"` // RFC3339, or ""
	Size      int64    `json:"size"`
	MultiArch bool     `json:"multiArch"`
	Keep      bool     `json:"keep"` // the one the next run keeps
}

type repoDetail struct {
	Name          string           `json:"name"`
	Manifests     []manifestDetail `json:"manifests"`
	Prunable      int              `json:"prunable"`
	PrunableBytes int64            `json:"prunableBytes"`
	Warning       string           `json:"warning"`
	Error         string           `json:"error"`
}

// repoNameRe validates a registry repository path before it is used in a URL.
var repoNameRe = regexp.MustCompile(`^[a-z0-9]+(?:[._/-][a-z0-9]+)*$`)

// scanRepoDetail resolves every manifest in one repo — its tags, created time,
// size, and whether the next run keeps or prunes it.
func scanRepoDetail(ctx context.Context, repo string) repoDetail {
	d := repoDetail{Name: repo, Manifests: []manifestDetail{}}
	tags, err := repoTags(ctx, repo)
	if err != nil {
		d.Error = err.Error()
		return d
	}

	byDigest := map[string]*manifestDetail{}
	facts := map[string]manifestFacts{}
	var order []string
	for _, tag := range tags {
		dg := manifestDigest(ctx, repo, tag)
		if dg == "" {
			continue
		}
		md, ok := byDigest[dg]
		if !ok {
			f := inspectManifest(ctx, repo, tag)
			facts[dg] = f
			md = &manifestDetail{Digest: dg, Size: f.Size, MultiArch: f.MultiArch}
			if f.HasTime {
				md.Created = f.Created.UTC().Format(time.RFC3339)
			}
			byDigest[dg] = md
			order = append(order, dg)
		}
		md.Tags = append(md.Tags, tag)
	}

	keep, any := newestDigest(facts)
	for _, dg := range order {
		d.Manifests = append(d.Manifests, *byDigest[dg])
	}
	switch {
	case len(byDigest) > 1 && any:
		for i := range d.Manifests {
			if d.Manifests[i].Digest == keep {
				d.Manifests[i].Keep = true
			} else {
				d.Prunable++
				d.PrunableBytes += d.Manifests[i].Size
			}
		}
	case len(byDigest) > 1 && !any:
		d.Warning = "no image timestamp — skipped"
	case len(d.Manifests) == 1:
		d.Manifests[0].Keep = true
	}
	// Kept manifest first, then newest-created first (unknowns last).
	sort.SliceStable(d.Manifests, func(i, j int) bool {
		if d.Manifests[i].Keep != d.Manifests[j].Keep {
			return d.Manifests[i].Keep
		}
		return d.Manifests[i].Created > d.Manifests[j].Created
	})
	return d
}

func scan(ctx context.Context) inventory {
	start := time.Now()
	inv := inventory{Repos: []repoInfo{}}
	repos, err := catalog(ctx)
	if err != nil {
		inv.Error = err.Error()
		inv.TookMs = time.Since(start).Milliseconds()
		return inv
	}

	results := make([]repoInfo, len(repos))
	jobs := make(chan int)
	var wg sync.WaitGroup
	for w := 0; w < scanWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				results[i] = scanRepo(ctx, repos[i])
			}
		}()
	}
	for i := range repos {
		select {
		case jobs <- i:
		case <-ctx.Done():
			inv.Partial = true
		}
		if inv.Partial {
			break
		}
	}
	close(jobs)
	wg.Wait()

	for _, r := range results {
		if r.Name == "" {
			continue // never scanned (timeout)
		}
		inv.Repos = append(inv.Repos, r)
		inv.RepoCount++
		inv.Manifests += r.Manifests
		inv.TagCount += r.Tags
		inv.Prunable += r.Prunable
		inv.PrunableBytes += r.PrunableBytes
	}
	// Most-prunable first — that is where the disk savings are.
	sort.SliceStable(inv.Repos, func(i, j int) bool {
		if inv.Repos[i].Prunable != inv.Repos[j].Prunable {
			return inv.Repos[i].Prunable > inv.Repos[j].Prunable
		}
		return inv.Repos[i].Name < inv.Repos[j].Name
	})
	inv.TookMs = time.Since(start).Milliseconds()
	return inv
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

// k8sDo issues an authenticated request to the API server. The token is read
// per call so rotated (bound) ServiceAccount tokens are always current.
func k8sDo(method, path string, body []byte) ([]byte, int, error) {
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
		req.Header.Set("Content-Type", "application/json")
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
	DryRun  *bool  `json:"dryRun"`  // parsed from the log, nil if unknown
	Deleted *int   `json:"deleted"` // manifests deleted, nil if unknown
	GC      string `json:"gc"`      // done | disabled | pending | error | ""
	Log     string `json:"log"`
}

// latestJob returns the newest Job whose name starts with the CronJob name.
func latestJob() (name, status, started string) {
	b, code, err := k8sDo(http.MethodGet, "/apis/batch/v1/namespaces/"+namespace+"/jobs", nil)
	if err != nil || code != http.StatusOK {
		return "", "", ""
	}
	var list struct {
		Items []struct {
			Metadata struct {
				Name              string    `json:"name"`
				CreationTimestamp time.Time `json:"creationTimestamp"`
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
		return "", "", ""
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
		return "", "", ""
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
	return j.Metadata.Name, status, started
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
	name, status, started := latestJob()
	if name == "" {
		return lastRun{Found: false}
	}
	lr := lastRun{Found: true, Job: name, Status: status, Started: started}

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
	// Surface the configured dry-run from the CronJob's DRY_RUN env.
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

// createManualJob clones the CronJob's jobTemplate into a one-off Job, the same
// way `kubectl create job --from=cronjob/...` does.
func createManualJob() (string, error) {
	cj, err := getCronjob()
	if err != nil {
		return "", fmt.Errorf("read cronjob: %w", err)
	}
	name := cronjobName + "-manual-" + time.Now().UTC().Format("20060102-150405")
	meta := map[string]any{
		"name":        name,
		"annotations": map[string]string{"cronjob.kubernetes.io/instantiate": "manual"},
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
		"spec":       cj.Spec.JobTemplate.Spec,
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
	RegistryURL string       `json:"registryURL"`
	Namespace   string       `json:"namespace"`
	Inventory   inventory    `json:"inventory"`
	LastRun     lastRun      `json:"lastRun"`
	CronJob     cronjobState `json:"cronjob"`
}

func handleState(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), scanTimeout)
	defer cancel()

	// Registry scan and Kubernetes lookups are independent — run them together.
	var s state
	s.RegistryURL = registryURL
	s.Namespace = namespace
	var wg sync.WaitGroup
	wg.Add(3)
	go func() { defer wg.Done(); s.Inventory = scan(ctx) }()
	go func() { defer wg.Done(); s.LastRun = lastRunState() }()
	go func() { defer wg.Done(); s.CronJob = cronjobInfo() }()
	wg.Wait()

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	json.NewEncoder(w).Encode(s)
}

func handleRepo(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Query().Get("name")
	if name == "" || !repoNameRe.MatchString(name) {
		http.Error(w, "invalid repo name", http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), scanTimeout)
	defer cancel()
	d := scanRepoDetail(ctx, name)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	json.NewEncoder(w).Encode(d)
}

func handleRun(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	name, err := createManualJob()
	if err != nil {
		http.Error(w, "failed to start cleanup: "+err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"job": name})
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
	http.HandleFunc("/run", handleRun)
	http.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { fmt.Fprintln(w, "ok") })

	addr := ":8080"
	log.Printf("registry-cleaner-viewer listening on %s (registry=%s ns=%s cronjob=%s inCluster=%t)",
		addr, registryURL, namespace, cronjobName, inCluster())
	log.Fatal(http.ListenAndServe(addr, nil))
}
