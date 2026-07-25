# registry-cleaner

A Helm chart that deploys a Kubernetes **CronJob** to keep a
[distribution/registry](https://github.com/distribution/distribution) (Docker
Registry v2) lean: for every repository it **keeps the newest few manifests per
a configurable retention policy and deletes the rest**, then reclaims disk by
running `registry garbage-collect` inside the registry pod.

## How it works

The registry has no retention/lifecycle feature — deletion is a two-step model,
and this chart automates both:

1. **Prune (HTTP API).** The job enumerates repos via `GET /v2/_catalog`, lists
   each repo's tags, resolves every tag to its manifest digest, and reads the
   image config's `created` timestamp. It then classifies each manifest and keeps
   the newest few per the [retention policy](#retention-policy), issuing
   `DELETE /v2/<repo>/manifests/<digest>` for the rest. This unlinks tags and
   removes manifests, but does **not** free disk.
2. **Garbage-collect (kubectl exec).** The job then execs
   `registry garbage-collect -m <config>` in the running registry pod, which does
   a mark-and-sweep and actually deletes the now-unreferenced blobs.

```
CronJob ──► GET /v2/_catalog ──► per repo: classify + keep newest N per policy
        └─► DELETE the surplus manifests (registry API)
        └─► kubectl exec registry-pod -- registry garbage-collect -m config.yml
```

## Retention policy

Retention is driven by three settings, seeded from `values.yaml` under
`retention:` and **editable at runtime from the viewer UI** (see below). Each
manifest falls into one of two classes, and each class keeps its newest few
independently:

- **Named** — the manifest carries at least one tag matching `namedTagPatterns`
  (a comma-separated list of shell globs, e.g. `latest, stable, v*, release-*`).
  Keeps the newest `keepNamed` (default `10`).
- **Unnamed** — everything else: ephemeral SHA/build/date tags. Keeps the newest
  `keepUnnamed` (default `1`).

Deletion is by digest, so removing a manifest drops *all* the tags pointing at
it. Ordering within a class is by the image's `created` timestamp; if a class has
more manifests than its keep count but none has a usable timestamp, the whole
class is kept (never guessed at) and a warning is logged.

**The default reproduces the original behaviour exactly:** with `namedTagPatterns`
empty, every manifest is unnamed, so `keepUnnamed: 1` keeps only the single
newest manifest per repository.

### Where the policy lives

The policy is stored in a ConfigMap (`<release>-policy`), which the cleaner Job
reads via `envFrom` and the viewer reads/writes via the Kubernetes API. The
viewer owns it at runtime: edits made in the UI are persisted there and
**preserved across `helm upgrade`** (the chart looks up existing values before
templating). To force a reset to `values.yaml`, delete the ConfigMap and upgrade.

### Requirements on the registry

- `storage.delete.enabled: true` in the registry config (the distribution image's
  `config-dev.yml` already sets this).
- The registry must be reachable at `registry.url` from the job's namespace.
- For the GC step, the registry pod must have the `registry` binary on `PATH`
  (the official image does) and be matched by `registry.selector`.

## Install

The defaults already target the cluster's registry (StatefulSet `registry` in
namespace `container-registry`, service `registry-service:5000`), so no
`--set` for wiring is needed.

```sh
helm install cleaner ./registry-cleaner --namespace container-registry

# Trigger an immediate run and read the log
kubectl -n container-registry create job --from=cronjob/cleaner-registry-cleaner cleaner-manual-1
kubectl -n container-registry logs -f job/cleaner-manual-1
```

**The scheduled run is always live** — it deletes. There is no chart-wide `dryRun` value: one used
to exist and defaulted to `true`, which meant a release could sit for months reporting successful
runs that reclaimed nothing. Previewing is now a per-run choice, made with the viewer's **Dry run**
button (or the `yq` recipe `helm install` prints in its notes).

## Web UI

An optional always-on **viewer** (enabled by default) gives you the key information at a glance
instead of trawling job logs — served at **https://registry-cleaner.oglimmer.com**:

- **Live registry inventory** — the viewer walks the registry API itself (the same
  catalog → tags → manifest → image-`created` logic as `clean.sh`) and shows every repository with
  its tag count, unique-manifest count, newest image, and **how many manifests the next run would
  prune**. It is an always-on dry-run preview: the "Prunable now" tile is what a real run would
  delete right now.
- **Last-run status** — succeeded / failed / running, dry-run vs live, manifests deleted, and GC
  result, parsed from the latest job. The full log is one collapsible click away, not the whole page.
- **Dry run** / **Run cleanup** — two separate triggers. Both create a `Job` from the CronJob much
  like `kubectl create job --from=cronjob/...`, but each overrides `DRY_RUN` in the cloned pod
  template: **Dry run** logs what it would delete and runs `garbage-collect --dry-run`, **Run
  cleanup** deletes for real and is behind a confirmation. Runs are labelled
  `registry-cleaner.oglimmer.com/dry-run`, and the server refuses a second run while one is still
  active — a live prune racing another run's GC can sweep blobs the first still needs.
- **Retention policy editor** — the keep counts and named-tag patterns (see
  [Retention policy](#retention-policy)) are editable inline. Saving writes the policy ConfigMap and
  kicks a rescan, so the inventory and the drill-down (which marks each manifest **keep**/**prune**
  and **named**) immediately reflect the new rules. The panel is read-only if the viewer is not
  running in-cluster.

It is a single static Go binary (embedded page) on a **distroless** image — no kubectl, it talks to
the Kubernetes API directly with its in-cluster `ServiceAccount` token. That account is scoped to
read jobs/pods/logs + the CronJob, `create jobs`, and `get`/`update`/`patch` the policy ConfigMap
(only that one) in the release namespace — it never touches the registry pod. Disable the UI entirely with
`--set viewer.enabled=false`.

### How the scan works

A full walk is one catalog call, one `tags/list` per repository, and — per tag — a `HEAD` to resolve
the digest plus (for each *unique* manifest) a manifest `GET` and a config-blob `GET`. On a registry
backed by network storage a single call takes seconds, so a few dozen repositories add up to minutes.

The viewer therefore **never scans inside an HTTP request**. A background pass walks the catalog and
publishes each repository as it finishes; `/api/state` only reads the latest snapshot and answers
immediately. Consequences worth knowing:

- Repositories in the catalog that the current pass has not reached yet are shown as **not scanned
  yet**, never omitted — the table always lists everything the registry reports.
- Manifest facts are keyed by digest and cached for the process lifetime (content at a digest is
  immutable), so passes after the first skip roughly two thirds of the requests.
- `viewer.scanIntervalSeconds` sets how often a pass runs; **Rescan** in the UI (`POST /api/rescan`)
  triggers one immediately. `viewer.registryConcurrency` caps total in-flight registry requests, so
  the UI cannot overload the registry it is inspecting.
- `viewer.requestTimeoutSeconds` bounds one request and must clear the registry's **worst** response,
  not its typical one — `/v2/_catalog` here has been measured at over 30s while its median is ~5s,
  and a timeout on the catalog fails the entire pass. The catalog is retried three times before a
  pass is abandoned, and a pass that dies there is retried after `retryIntervalSeconds` rather than
  waiting out the full interval.

If the OIDC session expires, the Ingress answers API calls with a cross-origin redirect to the
identity provider. The page detects that and says *session expired* with a sign-in button, rather
than letting the browser report it as an opaque `NetworkError`.

```
Browser ──(OIDC SSO)──► viewer ──► registry API      (inventory / prune preview)
                              └──► Kubernetes API     (last-run status + log, "run now")
```

### SSO (Google via Keycloak)

Access is gated at the Ingress by a **Traefik OIDC middleware** (Keycloak brokering Google login,
restricted to `allowedUsers`). The middleware holds the OIDC `clientSecret` **inline** (the plugin
can't read a Kubernetes Secret), so it is applied **out-of-band** and is not part of the chart:

```sh
cp oidc-middleware.example.yaml oidc-middleware.yaml   # git-ignored
# fill in clientSecret; adjust host / allowedUsers as needed
kubectl apply -f oidc-middleware.yaml
```

Keep the middleware name in sync with `viewer.ingress.oidcMiddleware` in `values.yaml`
(`<namespace>-registry-cleaner-oidc-auth@kubernetescrd`). To expose the UI **without** SSO, set that
value to `""` (not recommended).

**Session length.** `sessionDuration: "24h"` in the middleware keeps a login valid for a day; the
plugin renews the short-lived access token in the background, so the UI no longer bounces to the
login page every few minutes. Keycloak has to allow a window that long — with the defaults (**SSO
Session Idle 30m**, **SSO Session Max 10h**) Keycloak ends the session first and you are sent back
to log in regardless of what the middleware says. Raise both in the realm (or per client, via
Client Session Idle / Max) to at least 24h. This needs the plugin build that supports
`sessionDuration`; older builds ignore the field and expire with the access token.

### Build the viewer image

The cleaner CronJob needs no custom image, but the viewer does:

```sh
./build.sh   # buildx → registry.oglimmer.com/registry-cleaner-viewer (arm64), --push
```

Reach it without an Ingress via port-forward:

```sh
kubectl -n container-registry port-forward svc/cleaner-registry-cleaner-viewer 8080:80
# open http://localhost:8080
```

## Key values

| Value | Default | Description |
|-------|---------|-------------|
| `schedule` | `0 3 * * *` | Cron schedule for the cleanup. |
| `registry.url` | `http://registry-service.container-registry.svc.cluster.local:5000` | Registry HTTP API base URL. |
| `registry.namespace` | `container-registry` | Namespace the registry pod runs in (GC exec + RBAC). |
| `registry.selector` | `app=registry` | Label selector for the registry pod. |
| `registry.configPath` | `/etc/distribution/config.yml` | Registry config path **inside** the registry container. |
| `registry.insecure` | `false` | Skip TLS verification. |
| `registry.auth.existingSecret` | `""` | Secret with `username`/`password` keys for basic auth. |
| `gc.enabled` | `true` | Run `garbage-collect` after pruning. |
| `gc.deleteUntagged` | `true` | Pass `-m` so orphaned manifests are collected. |
| `retention.keepUnnamed` | `1` | Keep the newest N **unnamed** (ephemeral) manifests per repo. Seeds the policy ConfigMap; edit live in the viewer thereafter. |
| `retention.keepNamed` | `10` | Keep the newest N **named** (release) manifests per repo. Inert while `namedTagPatterns` is empty. |
| `retention.namedTagPatterns` | `""` | Comma-separated globs marking a tag as named (e.g. `latest, v*`). Empty ⇒ every manifest is unnamed. See [Retention policy](#retention-policy). |
| `rbac.create` | `true` | Create Role/RoleBinding for pod get+exec (needed for GC). |
| `viewer.enabled` | `true` | Deploy the web UI (Deployment + Service + RBAC + Ingress). |
| `viewer.ingress.host` | `registry-cleaner.oglimmer.com` | Public hostname for the UI. |
| `viewer.ingress.oidcMiddleware` | `default-registry-cleaner-oidc-auth@kubernetescrd` | Traefik OIDC SSO middleware (out-of-band). `""` = no SSO. |
| `viewer.image.repository` | `registry.oglimmer.com/registry-cleaner-viewer` | Viewer image (built by `build.sh`). |
| `viewer.scanIntervalSeconds` | `300` | How often a background registry scan pass starts. |
| `viewer.scanTimeoutSeconds` | `900` | Hard cap on one scan pass. |
| `viewer.requestTimeoutSeconds` | `120` | Ceiling on a single registry request — must clear the registry's *worst* response. |
| `viewer.registryConcurrency` | `16` | Ceiling on total in-flight registry requests. |

See [`values.yaml`](values.yaml) for the full list.

## A failed run fails loudly

`clean.sh` treats a registry error as a hard failure, not as an empty registry. If the catalog
request fails it logs the HTTP error *and the registry's own error document* and exits non-zero, so
the Job is marked failed and the viewer's "Last run" tile turns red. A failed `tags/list` warns with
the response body and skips just that repository.

This matters because the failure mode it replaces was silent: piping `curl` straight into `jq` hid
the request's exit status, so an unreachable or erroring registry produced `no repositories found;
nothing to prune` and a **successful** run that deleted nothing. If you see a cleaner Job that
"succeeds" while the viewer shows plenty of prunable manifests, that is the shape of the bug.

## "Newest" is by image `created`, not push time

The registry API doesn't expose per-tag push timestamps, so the cleaner ranks
manifests by the **image config `created` field** (build time). For the common
CI pattern — each build produces a newer image and pushes it — this matches
"latest push". Caveats:

- If you re-push an **older** image later, it will be treated as older and pruned.
- Manifest lists / OCI indexes (multi-arch) have no config; the cleaner descends
  into the first sub-manifest to read its `created`.
- If **no** manifest in a retention class yields a timestamp, that class is
  **kept** (a warning is logged) rather than risk deleting the wrong one.

To always keep a fixed moving tag (e.g. `latest`) or your release tags, add them
to `namedTagPatterns` in the [retention policy](#retention-policy) — named
manifests are kept independently of the ephemeral churn.

## Repo layout

All the logic is one shell script; the chart is just packaging.

```
scripts/clean.sh              <- the cleaner program (edit + shellcheck HERE)
templates/configmap.yaml      <- inlines scripts/clean.sh via {{ .Files.Get }}
templates/policy-configmap.yaml <- retention policy (viewer-editable; upgrade-safe)
templates/cronjob.yaml        <- runs /bin/sh /scripts/clean.sh on a schedule
templates/rbac.yaml           <- SA + Role/RoleBinding for the GC exec
templates/viewer-*.yaml       <- web UI: Deployment, Service, Ingress, RBAC
viewer/main.go                <- the UI server (registry inventory + Kubernetes API)
viewer/index.html             <- the UI page (embedded into the Go binary)
viewer/Dockerfile             <- viewer image = distroless static + the Go binary
build.sh                      <- buildx → registry-cleaner-viewer (arm64), --push
oidc-middleware.example.yaml  <- Traefik OIDC SSO middleware (fill in → apply out-of-band)
values.yaml                   <- configuration (targets the cluster by default)
```

`scripts/clean.sh` is the single source of truth. `helm package`/`template`
inlines it into the ConfigMap automatically, so just edit and lint the file:

```sh
shellcheck -s sh scripts/clean.sh
helm lint . && helm template cleaner . -n container-registry
```

## ⚠️ Safety

- **Run GC only while the registry is not accepting writes.** A push that lands
  during the mark phase can have its blobs swept. Schedule this during a quiet
  window, or put the registry in read-only mode around the run.
- Validate with the viewer's **Dry run** button before the first live run, and after any change to
  the keep/prune logic.
- `_catalog` and tags-list are paginated; `registry.pageSize` (default 1000)
  sets `?n=`. Newer `distribution` versions reject a too-large `n` with `400`
  (max ~1000), so don't raise it past your registry's cap. Full Link-header
  pagination is not implemented, so this also bounds how many repos/tags are seen.

## Uninstall

```sh
helm uninstall cleaner -n container-registry
```

The retention-policy ConfigMap (`<release>-policy`) carries `helm.sh/resource-policy: keep`, so it
**survives uninstall** — a reinstall keeps your saved policy. Delete it by hand for a clean removal:

```sh
kubectl delete configmap -n container-registry cleaner-registry-cleaner-policy
```
