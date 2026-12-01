# substrate-llm-orchestrator

`substrate-llm-orchestrator` is an inference-stack-agnostic drop-in reverse proxy in front of `atenet-router`, a pure-Go ZeroMQ session-event subscriber, and a central session lifecycle controller for Agent Substrate (`go.ate.dev/substrate`). It works with any inference router or serving stack that speaks the open two-surface session contract (ZeroMQ `PUB` `session.events` and HTTP `POST /v1alpha/sessions/{id}/state`), keeping inference KV cache residency and sandbox actor compute state aligned without CGO or `libzmq`.

## Architecture

`substrate-orchestrator` accepts any HTTP request or `HTTP CONNECT` tunnel that `atenet-router` accepts, subscribes to session events emitted by the inference stack, and keeps both planes in sync across unified session states (`NEW`, `RUNNING`, `ACTING`, `IDLE`, `DELETED`):

- **Drop-in `atenet-router` proxy**: Forwards every HTTP method and path (including `POST /execute`, `POST /v1alpha/envs/{id}/mcp`, `POST /v1alpha/tools/exec`, `GET`, `PUT`, and `DELETE`) plus `HTTP CONNECT` tunnels. Streaming Server-Sent Events (SSE) and chunked responses flush immediately without buffering (`FlushInterval: -1`).
- **Token-1 actor pre-warming**: When the inference stack emits `TOOL_CALL_DETECTED` over ZeroMQ, the orchestrator calls `ResumeActor` asynchronously so actor restore overlaps LLM argument decoding.
- **Long-TTFT and post-stop suspension**: When `REQUEST_ADMITTED` reports `estimated_ttft_ms` above `--break-even-ttft-ms`, or after `--stop-grace` following `finish_reason=stop`, the orchestrator suspends idle `tool-executor` actors while leaving `in-actor-agent` actors running.
- **Suspend barrier and KV duration hints**: Every proxied HTTP request and `HTTP CONNECT` tunnel serializes behind any in-flight suspend or pre-warm RPC, wakes a suspended actor before forwarding, tracks active execution for the full lifetime of the request or tunnel, and notifies the inference router with `ACTING` and `tool_duration_hint_ms` asynchronously when bound to a session.
- **Central dual-plane idle inferrer**: After `--idle-timeout` with no active LLM or actor traffic, one timer suspends the Substrate actor via `ateapi` and posts `IDLE` to the inference router so both planes transition together.

```mermaid
flowchart LR
	Client["Agent Client"] -->|"Any HTTP Method, SSE, or CONNECT"| Orch["substrate-orchestrator"]
	Infer["Inference Router"] -.->|"ZMQ PUB session.events"| Orch
	Orch -->|"POST /v1alpha/sessions/{id}/state"| Infer
	Orch -->|"Reverse proxy & CONNECT (direct mTLS or router-forwarder)"| Aterouter["atenet-router"]
	Orch -->|"gRPC Create, Resume, Suspend, Delete"| AteAPI["ateapi (api.ate-system.svc:443)"]
```

### Repository layout

- `pkg/protocol`: Standardized HTTP headers, `atenet-router` target resolution (`Ate-Target-Actor` and `Host` subdomain fallback), lifecycle enums, ZMQ `SessionEvent`, `SessionStateUpdateRequest`, and boundary validators.
- `pkg/clock`: Scalable `VirtualClock` (`Scale=1.0` in production, accelerated scaling in tests).
- `pkg/substrate`: `go.ate.dev/substrate v1.0.0` TLS gRPC `ATEClient` (with rotating ServiceAccount Bearer tokens, `context.WithoutCancel` actor cleanup, and live active, resuming, and suspended accounting), `ATEHTTPBridge`, rotating pod-certificate mTLS transport and `CONNECT` dialer, and allowlisted `ForwarderHandler`.
- `pkg/orchestrator`: Catch-all `atenet-router` reverse proxy (`ProxyHandler`), `HTTP CONNECT` tunneling, pure-Go `zmq4` subscriber, single-flight suspend and pre-warm linearization, and dual-plane idle inferrer.
- `cmd/substrate-orchestrator`: Standalone binary wiring the data-plane proxy, optional separate `--admin-addr` control listener, ZMQ subscriber, and optional in-process `ATEHTTPBridge`.
- `cmd/router-forwarder`: Optional scoped `ate-system/sa/ate-client` mTLS forwarder for environments that avoid modifying the `atenet-router` SPIFFE allowlist.
- `deploy/k8s`: Generic Kubernetes manifests for `substrate-orchestrator` (using `--admin-addr=:9090` for collision-free data-plane proxying on `:8090`) and `router-forwarder`.

## Drop-in `atenet-router` routing contract

`substrate-orchestrator` resolves the target actor on every proxied HTTP request and `HTTP CONNECT` tunnel in two steps:

1. **`Ate-Target-Actor` header (primary)**: Parses `<atespace>/<actor>` or `<atespace>/<actor>:<port>` with DNS-1123 label segments. Duplicate headers and comma-joined values fail with `400 Bad Request` to match `atenet-router` anti-smuggling rules. The proxy forwards the normalized canonical `<atespace>/<actor>` header to `atenet-router`.
2. **`Host` or `:authority` subdomain (fallback)**: When `Ate-Target-Actor` is absent, parses `<actor>.<atespace>.<domain>[:<port>]` (for example `actor-1.team-a.actor.local` or `actor-1.team-a.actors.resources.substrate.ate.dev:9090`) and injects canonical `Ate-Target-Actor: <atespace>/<actor>` upstream. IP literals and Kubernetes `.svc` service hostnames are rejected with `400 Bad Request`.

For `HTTP CONNECT` requests, the proxy resolves the target actor and port (from `Ate-Target-Actor` or the `CONNECT` authority), waits out any in-flight suspend, wakes the actor through `ResumeActor` if suspended, dials upstream `atenet-router` (over plain TCP or rotating mTLS), sends upstream `CONNECT`, and pipes bytes bidirectionally via `http.Hijacker` with TCP half-close support. Active tool accounting stays incremented for the entire lifetime of the tunnel so the idle inferrer does not suspend an actor mid-connection.

### Standardized HTTP headers

Callers that do not send `X-Session-Id` or `X-Actor-Role` still proxy cleanly: the orchestrator matches any existing session bound to the target actor or falls back to `<atespace>/<actor>` as the inferred session key without fabricating an upstream `X-Session-Id` header.

| Header | Required | Description |
| --- | --- | --- |
| `Ate-Target-Actor` | Yes (unless `Host` subdomain is set) | Target actor reference in `<atespace>/<actor>` or `<atespace>/<actor>:<port>` format. |
| `X-Session-Id` | No | Session identifier shared across the inference stack and Agent Substrate. When omitted, the orchestrator infers `<atespace>/<actor>` locally and forwards transparently. |
| `X-Actor-Role` | No | Actor participation role (`tool-executor` or `in-actor-agent`). Validated when present. |
| `X-Tool-Duration-Hint-Ms` | No | Non-negative estimated tool duration in milliseconds forwarded to the inference router for KV tiering decisions. |

## Data-plane and admin separation

Run `substrate-orchestrator` with `--admin-addr=:9090` for strict drop-in `atenet-router` deployments. In this mode, `--listen` (`:8090`) serves only `Orchestrator.ProxyHandler()` so in-actor paths such as `/healthz`, `/v1alpha/metrics`, or `/v1alpha/sessions/...` forward to the actor with zero path collisions, while `--admin-addr` serves orchestrator health, session control, metrics, and the optional `ATEHTTPBridge`.

When `--admin-addr` is empty, admin routes are muxed onto `--listen` alongside the catch-all proxy on `/` and direct `HTTP CONNECT` handling.

## Open inference-plane contract

`substrate-orchestrator` makes no assumptions about the serving engine or router implementation. Any inference router or serving stack can integrate by implementing two open contract surfaces:

1. **Outbound session events (ZMQ `PUB` on topic `session.events`)**: Emit lifecycle signals that `substrate-orchestrator` subscribes to via `--inference-zmq`.
2. **Inbound session-state updates (HTTP `POST /v1alpha/sessions/{id}/state`)**: Receive actor activity, duration hints, and idle or delete transitions posted to `--inference-url`.

### 1. ZMQ `PUB` `session.events` contract

`substrate-orchestrator` dials `--inference-zmq` with a pure-Go `zmq4` `SUB` socket subscribed to topic `session.events`. Each event is a two-frame message: `[topic, json_payload]`.

| `event_type` | Key fields | Orchestrator reaction (`--optimize=true`) |
| --- | --- | --- |
| `REQUEST_ADMITTED` | `session_id`, `state`, `estimated_ttft_ms` | Cancels grace timers, marks session `RUNNING`, and suspends idle `tool-executor` actors when `estimated_ttft_ms > break_even_ttft_ms`. |
| `TOOL_CALL_DETECTED` | `session_id`, `state`, `tool_call_detected`, `tool_name` | Marks session `ACTING` and triggers single-flight async `ResumeActor` (linearized behind any in-flight suspend). |
| `TURN_COMPLETED` | `session_id`, `state`, `finish_reason` | Decrements in-flight LLM count; arms `--stop-grace` suspend timer for `tool-executor` actors when `finish_reason == "stop"`. |

### 2. HTTP `POST /v1alpha/sessions/{id}/state` contract

The orchestrator sends `POST {inference-url}/v1alpha/sessions/{id}/state` with `X-Session-Id: {id}` and JSON body:

```json
{
	"state": "ACTING",
	"tool_duration_hint_ms": 12000,
	"tool_name": "run_tests",
	"actor_id": "default/sandbox-1",
	"actor_role": "tool-executor",
	"source": "orchestrator-tool-proxy"
}
```

The orchestrator emits three sources:

- `orchestrator-tool-proxy`: `ACTING` with `tool_duration_hint_ms` on proxied actor request arrival.
- `central-idle-inferrer`: `IDLE` after `--idle-timeout` with no active LLM or actor traffic.
- `orchestrator-delete`: `DELETED` on `DELETE /v1alpha/sessions/{id}`.

## Agent Substrate gRPC and `atenet-router` proxy

When `--ate-grpc-endpoint` is set, `substrate-orchestrator` dials `api.ate-system.svc:443` over TLS gRPC with `round_robin` balancing and per-RPC Bearer tokens re-read from `--ate-token-file` on every call. It mounts an in-process `ATEHTTPBridge` exposing actor lifecycle endpoints and live residency metrics on the admin listener (or `--listen` in single-port mode), and deletes all tracked actors on shutdown using `context.WithoutCancel`.

Upstream traffic to `atenet-router` supports two modes:

1. **Direct mTLS**: Set `--aterouter-url=https://atenet-router.ate-system.svc:443` and `--aterouter-cert-file=/var/run/ate/credential-bundle.pem`. The transport reloads rotated pod certificates automatically for both HTTP reverse proxying and `HTTP CONNECT` dials, and scopes mTLS strictly to the `atenet-router` host so plain HTTP calls to the inference router remain unaffected.
2. **Scoped forwarder**: Deploy `cmd/router-forwarder` inside `ate-system` under ServiceAccount `ate-client` with `--atespaces=<allowlist>`, then point `--aterouter-url` at the forwarder Service over plain HTTP. The forwarder enforces exact single-header `Ate-Target-Actor` allowlisting and forwards over rotating mTLS.

### Orchestrator HTTP endpoints

| Listener | Method and path | Description |
| --- | --- | --- |
| Proxy (`--listen`) | `* /*` and `CONNECT <host>:<port>` | Drop-in `atenet-router` reverse proxy and `CONNECT` tunnel preserving exact methods, paths, query strings, streaming SSE, headers, and upstream status codes, with `X-Orchestrator-Wake-Wait-Ms` response header. |
| Admin (`--admin-addr` or `--listen`) | `GET /healthz` | Liveness and readiness status (`{"ok": true, "optimize": ...}`). |
| Admin (`--admin-addr` or `--listen`) | `POST /v1alpha/sessions/{id}/bind` | Explicitly bind a session ID to `actor_id` (`<atespace>/<actor>`) and `actor_role`. |
| Admin (`--admin-addr` or `--listen`) | `GET /v1alpha/sessions/{id}` | Inspect tracked session state, actor state, and in-flight counters. |
| Admin (`--admin-addr` or `--listen`) | `DELETE /v1alpha/sessions/{id}` | Delete the bound Substrate actor and notify the inference router with `DELETED`. |
| Admin (`--admin-addr` or `--listen`) | `GET /v1alpha/metrics` | Orchestrator counters (`zmq_events_received`, `prewarm_triggers`, `ttft_suspends`, `stop_grace_suspends`, `idle_transitions`, `state_updates_sent`, `tools_proxied`). |
| Admin (`--admin-addr` or `--listen`) | `POST /v1alpha/actors` and `/v1alpha/actors/{atespace}/{actor}/{create,resume,suspend,delete}` | Mounted when `--ate-grpc-endpoint` is configured. |
| Admin (`--admin-addr` or `--listen`) | `GET /v1alpha/substrate/stats` | Live actor active, resuming, and suspended residency seconds and RPC counts (mounted with `--ate-grpc-endpoint`). |

## CLI flags

### `substrate-orchestrator`

| Flag | Default | Description |
| --- | --- | --- |
| `--listen` | `:8090` | HTTP listen address for the drop-in `atenet-router` proxy (and admin routes when `--admin-addr` is empty). |
| `--admin-addr` | `""` | Optional separate HTTP listen address for orchestrator admin and control routes (`/healthz`, `/v1alpha/sessions/...`, `/v1alpha/metrics`, `/v1alpha/actors/...`). |
| `--aterouter-url` | `http://127.0.0.1:8091` | Upstream `atenet-router` URL (`https://...` direct mTLS or `http://...` forwarder). |
| `--aterouter-server-name` | `""` | Optional TLS server name override for `https` `--aterouter-url`. |
| `--aterouter-cert-file` | `""` | Rotating pod `credential-bundle.pem` for direct mTLS. |
| `--ateapi-url` | `""` | Optional external HTTP `ateapi` URL (auto-wired to in-process bridge when `--ate-grpc-endpoint` is set). |
| `--ate-grpc-endpoint` | `""` | Agent Substrate gRPC control plane endpoint (for example `api.ate-system.svc:443`). |
| `--ate-server-name` | `""` | Optional TLS server name override for `--ate-grpc-endpoint`. |
| `--ate-ca-file` | `/var/run/ate/ca.crt` | PEM CA bundle verifying Substrate TLS servers. |
| `--ate-token-file` | `/var/run/ate/token` | Projected Kubernetes ServiceAccount token file for `ateapi` gRPC. |
| `--ate-atespace` | `default` | Default Substrate atespace for actor lifecycle routes. |
| `--ate-template` | `agent-sandbox` | Default Substrate `ActorTemplate` name. |
| `--ate-suspend-mode` | `sync` | `SuspendActor` durability mode: `sync` or `async`. |
| `--inference-url` | `http://127.0.0.1:8080` | Inference router base URL for session-state updates. |
| `--inference-zmq` | `tcp://127.0.0.1:5557` | Inference stack ZMQ `PUB` endpoint to subscribe to. |
| `--optimize` | `true` | Enable ZMQ reactions and dual-plane idle inference (`false` runs pure proxy control mode). |
| `--time-scale` | `1.0` | Time dilation factor (`1.0` for real-time production). |
| `--break-even-ttft-ms` | `1000.0` | TTFT threshold in milliseconds to suspend idle `tool-executor` actors. |
| `--stop-grace` | `2s` | Grace window after `finish_reason=stop` before suspending. |
| `--idle-timeout` | `10m` | Inactivity window before central dual-plane `IDLE` transition. |
| `--cleanup-timeout` | `30s` | Timeout for `context.WithoutCancel` tracked-actor cleanup on exit. |

### `router-forwarder`

| Flag | Default | Description |
| --- | --- | --- |
| `--listen` | `:8080` | HTTP listen address. |
| `--router-url` | `https://atenet-router.ate-system.svc:443` | Upstream `atenet-router` HTTPS base URL. |
| `--router-server-name` | `atenet-router.ate-system.svc` | TLS server name of `atenet-router`. |
| `--ca-file` | `/var/run/ate/ca.crt` | PEM CA bundle verifying `atenet-router`. |
| `--cert-file` | `/var/run/ate/credential-bundle.pem` | Rotating pod credential bundle (key and certificate chain). |
| `--atespaces` | `default` | Comma-separated allowlisted atespaces. |

## Quickstart

Run the race-enabled unit and integration test suite:

```bash
go test -race -count=1 ./...
```

Build static Linux binaries:

```bash
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o bin/substrate-orchestrator ./cmd/substrate-orchestrator
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o bin/router-forwarder ./cmd/router-forwarder
```

Run `substrate-orchestrator` locally as a strict drop-in proxy with a separate admin port:

```bash
go run ./cmd/substrate-orchestrator \
	--listen=:8090 \
	--admin-addr=:9090 \
	--aterouter-url=https://atenet-router.ate-system.svc:443 \
	--aterouter-cert-file=/var/run/ate/credential-bundle.pem \
	--ate-grpc-endpoint=api.ate-system.svc:443 \
	--ate-ca-file=/var/run/ate/ca.crt \
	--ate-token-file=/var/run/ate/token \
	--inference-url=http://127.0.0.1:8080 \
	--inference-zmq=tcp://127.0.0.1:5557
```

Build container images:

```bash
docker build -t substrate-orchestrator:latest .
docker build --target router-forwarder -t router-forwarder:latest .
```

Deploy to Kubernetes after updating the image and endpoint placeholders in `deploy/k8s/`:

```bash
kubectl apply -f deploy/k8s/router-forwarder.yaml
kubectl apply -f deploy/k8s/substrate-orchestrator.yaml
```

## License

Apache License 2.0. See [LICENSE](LICENSE).
