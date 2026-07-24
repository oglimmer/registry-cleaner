#!/bin/bash
# Build & push the registry-cleaner web UI image (arm64 for the k3s/Pi cluster).
# The cleaner itself needs no image — it runs the public alpine/k8s image + scripts/clean.sh.
set -eu

IMAGE="${IMAGE:-registry.oglimmer.com/registry-cleaner-viewer}"
PLATFORM="${PLATFORM:-linux/arm64}"

# --provenance=false / --sbom=false: push a plain single-arch image. Otherwise
# buildx wraps it in an OCI image index with an attestation manifest + empty
# blob, which the distribution registry rejects with "invalid content range".
docker buildx build \
    --tag "$IMAGE" \
    --platform "$PLATFORM" \
    --provenance=false \
    --sbom=false \
    --push \
    viewer/ -f viewer/Dockerfile
