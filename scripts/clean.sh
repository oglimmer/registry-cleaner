#!/usr/bin/env sh
# Prune all-but-newest manifests from every repository in a registry, then
# (optionally) run garbage-collect in the registry pod to reclaim disk.
#
# Config comes entirely from environment variables (see the CronJob spec).
#
# shellcheck disable=SC2086  # $CURL_OPTS/$AUTH_OPTS are split into args on purpose
set -eu

log() { printf '%s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }

: "${REGISTRY_URL:?REGISTRY_URL is required}"
DRY_RUN="${DRY_RUN:-true}"
PAGE_SIZE="${PAGE_SIZE:-1000}"
INSECURE="${INSECURE:-false}"
GC_ENABLED="${GC_ENABLED:-false}"
GC_DELETE_UNTAGGED="${GC_DELETE_UNTAGGED:-true}"
REGISTRY_NAMESPACE="${REGISTRY_NAMESPACE:-}"
REGISTRY_SELECTOR="${REGISTRY_SELECTOR:-}"
REGISTRY_CONFIG="${REGISTRY_CONFIG:-/etc/distribution/config.yml}"

# ---- curl helpers -------------------------------------------------------
CURL_OPTS="-sS --fail-with-body"
[ "$INSECURE" = "true" ] && CURL_OPTS="$CURL_OPTS -k"
AUTH_OPTS=""
if [ -n "${REGISTRY_USER:-}" ]; then
  AUTH_OPTS="-u ${REGISTRY_USER}:${REGISTRY_PASSWORD:-}"
fi

ACCEPT='application/vnd.docker.distribution.manifest.v2+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.oci.image.manifest.v1+json, application/vnd.oci.image.index.v1+json'

reg_get()  { curl $CURL_OPTS $AUTH_OPTS -H "Accept: $ACCEPT" "${REGISTRY_URL}$1"; }
reg_head() { curl $CURL_OPTS $AUTH_OPTS -I -H "Accept: $ACCEPT" "${REGISTRY_URL}$1"; }
reg_del()  { curl $CURL_OPTS $AUTH_OPTS -X DELETE "${REGISTRY_URL}$1"; }

# digest a tag resolves to (from the Docker-Content-Digest response header)
tag_digest() {
  reg_head "/v2/$1/manifests/$2" 2>/dev/null \
    | tr -d '\r' \
    | awk -F': ' 'tolower($1)=="docker-content-digest"{print $2}'
}

# image "created" timestamp for a repo + reference (tag or digest).
# Descends into the first sub-manifest for manifest-lists / OCI indexes.
# Prints an RFC3339 timestamp, or "0000-00-00T00:00:00Z" if unknown.
created_ts() {
  _repo="$1"; _ref="$2"
  _body="$(reg_get "/v2/${_repo}/manifests/${_ref}" 2>/dev/null || true)"
  [ -z "$_body" ] && { echo "0000-00-00T00:00:00Z"; return; }
  _mt="$(printf '%s' "$_body" | jq -r '.mediaType // ""' 2>/dev/null || echo '')"
  case "$_mt" in
    *manifest.list*|*image.index*)
      _sub="$(printf '%s' "$_body" | jq -r '.manifests[0].digest // ""' 2>/dev/null || echo '')"
      [ -z "$_sub" ] && { echo "0000-00-00T00:00:00Z"; return; }
      created_ts "$_repo" "$_sub"; return ;;
  esac
  _cfg="$(printf '%s' "$_body" | jq -r '.config.digest // ""' 2>/dev/null || echo '')"
  [ -z "$_cfg" ] && { echo "0000-00-00T00:00:00Z"; return; }
  _ts="$(curl $CURL_OPTS $AUTH_OPTS "${REGISTRY_URL}/v2/${_repo}/blobs/${_cfg}" 2>/dev/null \
         | jq -r '.created // ""' 2>/dev/null || echo '')"
  [ -z "$_ts" ] && _ts="0000-00-00T00:00:00Z"
  echo "$_ts"
}

# ---- prune --------------------------------------------------------------
log "registry-cleaner starting (dry-run=${DRY_RUN}) against ${REGISTRY_URL}"

# Fetch the catalog into a file first. Piping straight into jq would hide a
# failed request behind jq's exit status and report an unreachable registry as
# "no repositories" — a silent no-op that looks like a successful run. Because
# CURL_OPTS carries --fail-with-body, the file holds the registry's own error
# document on failure, which is what we want in the log.
CATALOG="$(mktemp)"
CATALOG_ERR="$(mktemp)"
if ! reg_get "/v2/_catalog?n=${PAGE_SIZE}" >"$CATALOG" 2>"$CATALOG_ERR"; then
  log "ERROR could not list repositories from ${REGISTRY_URL}: $(tr '\n' ' ' <"$CATALOG_ERR")"
  log "ERROR registry response: $(head -c 500 "$CATALOG")"
  rm -f "$CATALOG" "$CATALOG_ERR"
  exit 1
fi
if ! REPOS="$(jq -r '.repositories[]?' <"$CATALOG" 2>/dev/null)"; then
  log "ERROR catalog was not valid JSON: $(head -c 500 "$CATALOG")"
  rm -f "$CATALOG" "$CATALOG_ERR"
  exit 1
fi
rm -f "$CATALOG" "$CATALOG_ERR"

if [ -z "$REPOS" ]; then
  log "registry reports no repositories; nothing to prune"
fi

DELETED=0
for repo in $REPOS; do
  # Same reasoning as the catalog: distinguish "no tags" from "the request
  # failed", so a broken repo is reported instead of quietly looking empty.
  TAGS_FILE="$(mktemp)"
  if ! reg_get "/v2/${repo}/tags/list?n=${PAGE_SIZE}" >"$TAGS_FILE" 2>/dev/null; then
    log "${repo}: WARNING could not list tags ($(head -c 200 "$TAGS_FILE")); skipping"
    rm -f "$TAGS_FILE"
    continue
  fi
  TAGS="$(jq -r '.tags[]?' <"$TAGS_FILE" 2>/dev/null || true)"
  rm -f "$TAGS_FILE"
  if [ -z "$TAGS" ]; then
    log "${repo}: no tags, skipping"
    continue
  fi

  # Build a unique "digest<TAB>created_ts" table for this repo.
  TABLE="$(mktemp)"
  for tag in $TAGS; do
    dgst="$(tag_digest "$repo" "$tag")"
    [ -z "$dgst" ] && continue
    grep -q "^${dgst}	" "$TABLE" && continue   # already have this manifest
    ts="$(created_ts "$repo" "$tag")"
    printf '%s\t%s\n' "$dgst" "$ts" >> "$TABLE"
  done

  COUNT="$(wc -l < "$TABLE" | tr -d ' ')"
  if [ "$COUNT" -le 1 ]; then
    log "${repo}: ${COUNT} manifest(s), nothing to prune"
    rm -f "$TABLE"
    continue
  fi

  # Newest = max created_ts. RFC3339 in a fixed format sorts lexically.
  KEEP_LINE="$(sort -t'	' -k2 "$TABLE" | tail -n1)"
  KEEP_DGST="$(printf '%s' "$KEEP_LINE" | cut -f1)"
  KEEP_TS="$(printf '%s' "$KEEP_LINE" | cut -f2)"

  if [ "$KEEP_TS" = "0000-00-00T00:00:00Z" ]; then
    log "${repo}: WARNING could not determine any push/created timestamp; skipping to avoid deleting the wrong manifest"
    rm -f "$TABLE"
    continue
  fi

  log "${repo}: keeping newest manifest ${KEEP_DGST} (created ${KEEP_TS})"
  while IFS='	' read -r dgst ts; do
    [ "$dgst" = "$KEEP_DGST" ] && continue
    if [ "$DRY_RUN" = "true" ]; then
      log "${repo}: DRY-RUN would delete manifest ${dgst} (created ${ts})"
    else
      if reg_del "/v2/${repo}/manifests/${dgst}" >/dev/null; then
        log "${repo}: deleted manifest ${dgst} (created ${ts})"
        DELETED=$((DELETED + 1))
      else
        log "${repo}: ERROR failed to delete manifest ${dgst}"
      fi
    fi
  done < "$TABLE"
  rm -f "$TABLE"
done

log "prune complete; ${DELETED} manifest(s) deleted"

# ---- garbage-collect ----------------------------------------------------
if [ "$GC_ENABLED" != "true" ]; then
  log "gc disabled; disk not reclaimed. Done."
  exit 0
fi

if [ -z "$REGISTRY_NAMESPACE" ] || [ -z "$REGISTRY_SELECTOR" ]; then
  log "ERROR gc enabled but REGISTRY_NAMESPACE/REGISTRY_SELECTOR unset"
  exit 1
fi

POD="$(kubectl -n "$REGISTRY_NAMESPACE" get pods -l "$REGISTRY_SELECTOR" \
        --field-selector=status.phase=Running \
        -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
if [ -z "$POD" ]; then
  log "ERROR no running registry pod matched -l ${REGISTRY_SELECTOR} in ns ${REGISTRY_NAMESPACE}"
  exit 1
fi

GC_ARGS="garbage-collect"
[ "$DRY_RUN" = "true" ] && GC_ARGS="$GC_ARGS --dry-run"
[ "$GC_DELETE_UNTAGGED" = "true" ] && GC_ARGS="$GC_ARGS -m"
GC_ARGS="$GC_ARGS $REGISTRY_CONFIG"

log "running: kubectl exec ${POD} -- registry ${GC_ARGS}"
# shellcheck disable=SC2086
kubectl -n "$REGISTRY_NAMESPACE" exec "$POD" -- registry $GC_ARGS
log "garbage-collect finished. Done."
