# syntax=docker/dockerfile:1
# --- Stage 1: build a static binary with the full Go toolchain ---
FROM golang:1.27-alpine AS build
WORKDIR /src
# Copy go.mod/go.sum first so dependency downloads are cached between builds.
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/gateway ./cmd/gateway

# --- Stage 2: copy only the binary into a tiny image with no shell ---
# Numeric user (distroless "nonroot") so Kubernetes runAsNonRoot can verify it.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/gateway /gateway
EXPOSE 8080
USER 65532:65532
ENTRYPOINT ["/gateway"]
