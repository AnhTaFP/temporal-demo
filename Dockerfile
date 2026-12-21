# One image holds every Go binary: services pick theirs with `entrypoint` in
# docker-compose.yml. Building once keeps builds fast on small Colima VMs and
# works with the classic builder (no BuildKit features needed).

FROM golang:1.27-alpine AS build
WORKDIR /src
ENV CGO_ENABLED=0 GOFLAGS=-trimpath
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN mkdir -p /out && \
    for svc in order payment delivery billing orchestrator; do \
      go build -ldflags="-s -w" -o /out/$svc ./services/$svc || exit 1; \
    done && \
    go build -ldflags="-s -w" -o /out/foodctl ./cmd/foodctl

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/ /app/
USER nonroot:nonroot
ENTRYPOINT ["/app/foodctl"]
