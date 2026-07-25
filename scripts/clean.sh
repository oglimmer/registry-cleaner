#!/usr/bin/env sh
# Prune old manifests from every repository in a registry per a retention
# policy, then (optionally) run garbage-collect in the registry pod to reclaim
# disk.
#
# Retention keeps the newest N manifests in each of two classes, decided by tag:
# a manifest is "named" if any of its tags matches NAMED_TAG_PATTERNS (a
# comma-separated glob list, e.g. "latest, stable, v*, release-*"), otherwise it
# is "unnamed". KEEP_NAMED / KEEP_UNNAMED set each class's keep count. With an
# empty pattern list every manifest is unnamed, so the default (KEEP_UNNAMED=1)
# reproduces the original "keep only the newest" behaviour.
#
# Config comes entirely from environment variables (see the CronJob spec); the
# retention knobs are sourced from a ConfigMap the viewer edits at runtime.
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

# Retention policy. Defaults reproduce the historical keep-only-newest behaviour
# (no named patterns => everything is unnamed => keep the single newest).
KEEP_NAMED="${KEEP_NAMED:-10}"
KEEP_UNNAMED="${KEEP_UNNAMED:-1}"
NAMED_TAG_PATTERNS="${NAMED_TAG_PATTERNS:-}"

# Guard against a non-numeric value slipping in from the ConfigMap: fall back to
# the safe default rather than letting arithmetic below fail under `set -e`.
case "$KEEP_NAMED" in *[!0-9]*|"") KEEP_NAMED=10 ;; esac
case "$KEEP_UNNAMED" in *[!0-9]*|"") KEEP_UNNAMED=1 ;; esac

# tag_is_named TAG -> 0 (true) if TAG matches any glob in NAMED_TAG_PATTERNS.
tag_is_named() {
  [ -n "$NAMED_TAG_PATTERNS" ] || return 1
  _t="$1"
  _oldifs="$IFS"; IFS=','
  for _p in $NAMED_TAG_PATTERNS; do
    IFS="$_oldifs"
    # trim surrounding whitespace so "latest, v*" works as written
    _p="${_p#"${_p%%[![:space:]]*}"}"
    _p="${_p%"${_p##*[![:space:]]}"}"
    [ -n "$_p" ] || { IFS=','; continue; }
    # shellcheck disable=SC2254  # the glob in $_p is matched on purpose
    case "$_t" in
      $_p) return 0 ;;
    esac
    IFS=','
  done
  IFS="$_oldifs"
  return 1
}

# class_prune CLASS KEEP IN_TABLE OUT_FILE REPO
# IN_TABLE lines are "digest<TAB>ts"; appends the "digest<TAB>ts" of every
# manifest to prune (all but the newest KEEP) to OUT_FILE. If the class has more
# than KEEP manifests but none carries a usable timestamp, it keeps them all and
# warns rather than guessing which is newest — matching the original safety net.
class_prune() {
  _class="$1"; _keep="$2"; _in="$3"; _out="$4"; _repo="$5"
  _n="$(wc -l < "$_in" | tr -d ' ')"
  [ "$_n" -gt "$_keep" ] || return 0
  if [ "$_keep" -gt 0 ] && ! grep -qv '	0000-00-00T00:00:00Z$' "$_in"; then
    log "${_repo}: WARNING ${_n} ${_class} manifest(s) but no image timestamp; keeping all to avoid deleting the wrong one"
    return 0
  fi
  # Sort newest-first (RFC3339 sorts lexically; the zero timestamp sorts last),
  # drop the KEEP newest, and the remainder are pruned.
  sort -t'	' -k2 -r "$_in" | tail -n +"$((_keep + 1))" >> "$_out"
}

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
log "policy: keep newest ${KEEP_NAMED} named + ${KEEP_UNNAMED} unnamed manifest(s); named patterns: ${NAMED_TAG_PATTERNS:-<none>}"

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

  # Build a unique "digest<TAB>created_ts" table for this repo, plus the set of
  # digests carrying at least one named tag. A manifest is classified named if
  # ANY of its tags matches a pattern, so the flag is OR-ed across tags.
  TABLE="$(mktemp)"
  NAMED_SET="$(mktemp)"
  for tag in $TAGS; do
    dgst="$(tag_digest "$repo" "$tag")"
    [ -z "$dgst" ] && continue
    if tag_is_named "$tag"; then
      grep -qxF "$dgst" "$NAMED_SET" || printf '%s\n' "$dgst" >> "$NAMED_SET"
    fi
    grep -q "^${dgst}	" "$TABLE" && continue   # ts already recorded for this manifest
    ts="$(created_ts "$repo" "$tag")"
    printf '%s\t%s\n' "$dgst" "$ts" >> "$TABLE"
  done

  COUNT="$(wc -l < "$TABLE" | tr -d ' ')"
  if [ "$COUNT" -eq 0 ]; then
    log "${repo}: no manifests, nothing to prune"
    rm -f "$TABLE" "$NAMED_SET"
    continue
  fi

  # Split the table into the two retention classes.
  NAMED_TABLE="$(mktemp)"
  UNNAMED_TABLE="$(mktemp)"
  while IFS='	' read -r dgst ts; do
    if grep -qxF "$dgst" "$NAMED_SET"; then
      printf '%s\t%s\n' "$dgst" "$ts" >> "$NAMED_TABLE"
    else
      printf '%s\t%s\n' "$dgst" "$ts" >> "$UNNAMED_TABLE"
    fi
  done < "$TABLE"
  NAMED_COUNT="$(wc -l < "$NAMED_TABLE" | tr -d ' ')"
  UNNAMED_COUNT="$(wc -l < "$UNNAMED_TABLE" | tr -d ' ')"

  # Decide what to prune in each class independently.
  PRUNE_FILE="$(mktemp)"
  class_prune "named"   "$KEEP_NAMED"   "$NAMED_TABLE"   "$PRUNE_FILE" "$repo"
  class_prune "unnamed" "$KEEP_UNNAMED" "$UNNAMED_TABLE" "$PRUNE_FILE" "$repo"

  PRUNE_COUNT="$(wc -l < "$PRUNE_FILE" | tr -d ' ')"
  log "${repo}: ${COUNT} manifest(s) (${NAMED_COUNT} named, ${UNNAMED_COUNT} unnamed); keeping newest ${KEEP_NAMED}/${KEEP_UNNAMED}, ${PRUNE_COUNT} prunable"
  if [ "$PRUNE_COUNT" -gt 0 ]; then
    while IFS='	' read -r dgst ts; do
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
    done < "$PRUNE_FILE"
  fi
  rm -f "$TABLE" "$NAMED_SET" "$NAMED_TABLE" "$UNNAMED_TABLE" "$PRUNE_FILE"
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
