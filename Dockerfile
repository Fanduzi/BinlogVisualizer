FROM gcr.io/distroless/cc-debian12:nonroot AS runtime

ARG VERSION=dev
ARG COMMIT=

LABEL org.opencontainers.image.title="BinlogViz" \
      org.opencontainers.image.description="Local CLI for MySQL ROW binlog analysis, rollback SQL generation, and diff/trend workflows" \
      org.opencontainers.image.source="https://github.com/Fanduzi/BinlogVisualizer" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${COMMIT}"

WORKDIR /work
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/binlogviz"]

FROM runtime AS release

ARG TARGETARCH
COPY --chmod=0755 ${TARGETARCH}/binlogviz /usr/local/bin/binlogviz

FROM golang:1.26.10-bookworm AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY main.go ./
COPY cmd ./cmd
COPY internal ./internal

ARG VERSION=dev
ARG COMMIT=
ARG COMMIT_TIME=

RUN CGO_ENABLED=1 go build -buildvcs=false -trimpath \
    -ldflags "-s -w -X binlogviz/internal/version.Version=${VERSION} -X binlogviz/internal/version.Commit=${COMMIT} -X binlogviz/internal/version.CommitTime=${COMMIT_TIME} -linkmode external -extldflags '-static-libstdc++ -static-libgcc'" \
    -o /out/binlogviz .

FROM runtime AS source

COPY --from=builder --chmod=0755 /out/binlogviz /usr/local/bin/binlogviz
