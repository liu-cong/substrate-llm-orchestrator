# syntax=docker/dockerfile:1

ARG GO_VERSION=1.27

FROM golang:${GO_VERSION} AS builder
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o /out/substrate-orchestrator ./cmd/substrate-orchestrator && \
    CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o /out/router-forwarder ./cmd/router-forwarder

FROM gcr.io/distroless/static-debian12:nonroot AS router-forwarder
COPY --from=builder /out/router-forwarder /usr/local/bin/router-forwarder
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/router-forwarder"]

FROM gcr.io/distroless/static-debian12:nonroot AS substrate-orchestrator
COPY --from=builder /out/substrate-orchestrator /usr/local/bin/substrate-orchestrator
EXPOSE 8090
ENTRYPOINT ["/usr/local/bin/substrate-orchestrator"]
