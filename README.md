# registry-cleaner

A Helm chart that deploys a Kubernetes **CronJob** to keep a
[distribution/registry](https://github.com/distribution/distribution) (Docker
Registry v2) lean: for every repository it **keeps only the newest manifest and
deletes the rest**, then reclaims disk by running `registry garbage-collect`
inside the registry pod.

## How it works

The registry has no retention/lifecycle feature — deletion is a two-step model,
and this chart automates both:

1. **Prune (HTTP API).** The job enumerates repos via `GET /v2/_catalog`, lists
   each repo's tags, resolves every tag to its manifest digest, and reads the
   image config's `created` timestamp. It keeps the manifest with the newest
   `created` time and issues `DELETE /v2/<repo>/manifests/<digest>` for all the
   others. This unlinks tags and removes manifests, but does **not** free disk.
2. **Garbage-collect (kubectl exec).** The job then execs
   `registry garbage-collect -m <config>` in the running registry pod, which does
   a mark-and-sweep and actually deletes the now-unreferenced blobs.

```
CronJob ──► GET /v2/_catalog ──► per repo: pick newest manifest by created ts
        └─► DELETE the older manifests (registry API)
        └─► kubectl exec registry-pod -- registry garbage-collect -m config.yml
```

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
# 1. Dry-run first (default): see what WOULD be deleted, delete nothing.
helm install cleaner ./registry-cleaner --namespace container-registry

# Trigger an immediate run and read the log
kubectl -n container-registry create job --from=cronjob/cleaner-registry-cleaner cleaner-manual-1
kubectl -n container-registry logs -f job/cleaner-manual-1

# 2. Happy with the plan? Turn off dry-run.
helm upgrade cleaner ./registry-cleaner --reuse-values --set dryRun=false
```

## Key values

| Value | Default | Description |
|-------|---------|-------------|
| `schedule` | `0 3 * * *` | Cron schedule for the cleanup. |
| `dryRun` | `true` | Log intended deletions + `garbage-collect --dry-run`; change nothing. |
| `registry.url` | `http://registry-service.container-registry.svc.cluster.local:5000` | Registry HTTP API base URL. |
| `registry.namespace` | `container-registry` | Namespace the registry pod runs in (GC exec + RBAC). |
| `registry.selector` | `app=registry` | Label selector for the registry pod. |
| `registry.configPath` | `/etc/distribution/config.yml` | Registry config path **inside** the registry container. |
| `registry.insecure` | `false` | Skip TLS verification. |
| `registry.auth.existingSecret` | `""` | Secret with `username`/`password` keys for basic auth. |
| `gc.enabled` | `true` | Run `garbage-collect` after pruning. |
| `gc.deleteUntagged` | `true` | Pass `-m` so orphaned manifests are collected. |
| `rbac.create` | `true` | Create Role/RoleBinding for pod get+exec (needed for GC). |

See [`values.yaml`](values.yaml) for the full list.

## "Newest" is by image `created`, not push time

The registry API doesn't expose per-tag push timestamps, so the cleaner ranks
manifests by the **image config `created` field** (build time). For the common
CI pattern — each build produces a newer image and pushes it — this matches
"latest push". Caveats:

- If you re-push an **older** image later, it will be treated as older and pruned.
- Manifest lists / OCI indexes (multi-arch) have no config; the cleaner descends
  into the first sub-manifest to read its `created`.
- If **no** manifest in a repo yields a timestamp, that repo is **skipped** (a
  warning is logged) rather than risk deleting the wrong one.

If you'd rather key off a fixed moving tag (e.g. always keep `latest`), that's a
small change to [`scripts/clean.sh`](scripts/clean.sh) — open an issue/ask.

## Repo layout

All the logic is one shell script; the chart is just packaging.

```
scripts/clean.sh            <- the program (edit + shellcheck HERE)
templates/configmap.yaml    <- inlines scripts/clean.sh via {{ .Files.Get }}
templates/cronjob.yaml      <- runs /bin/sh /scripts/clean.sh on a schedule
templates/rbac.yaml         <- SA + Role/RoleBinding for the GC exec
values.yaml                 <- configuration (targets the cluster by default)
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
- Always validate with `dryRun=true` first.
- `_catalog` and tags-list are paginated; `registry.pageSize` (default 10000)
  sets `?n=`. If you exceed that, raise it (full Link-header pagination is not
  implemented).

## Uninstall

```sh
helm uninstall cleaner -n registry
```
