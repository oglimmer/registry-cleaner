# The viewer talks to the Kubernetes and registry APIs directly (no kubectl), so
# it ships as a single static binary on a distroless base — tiny, non-root, and
# with no large base-image layers to push.
FROM --platform=$BUILDPLATFORM golang:1.23-alpine AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY go.mod ./
COPY main.go index.html ./
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/viewer .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/viewer /usr/local/bin/registry-cleaner-viewer
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/registry-cleaner-viewer"]
