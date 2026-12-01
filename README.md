# substrate-llm-orchestrator

`substrate-llm-orchestrator` is a standalone reverse proxy, pure-Go ZeroMQ session-event subscriber, and central session lifecycle orchestrator that bridges `llm-d` and Agent Substrate (`go.ate.dev/substrate`). It keeps inference KV cache residency and sandbox actor compute state aligned without CGO or `libzmq`.

## Architecture

The orchestrator sits in front of `atenet-router` on the tool execution path and subscribes to session events emitted by `llm-d`. From these two streams, it infers unified session state (`NEW`, `RUNNING`, `ACTING`, `IDLE`, `DELETED`) and coordinates both planes:

- **Token-1 actor pre-warming**: When `llm-d` emits `TOOL_CALL_DETECTED` over ZMQ, the orchestrator asynchronously invokes `ResumeActor` so actor restore overlaps LLM argument decoding.
- **Long-TTFT and post-stop suspension**: When `REQUEST_ADMITTED` reports `estimated_ttft_ms` above `--break-even-ttft-ms`, or after `--stop-grace` following `finish_reason=stop`, the orchestrator suspends idle `tool-executor` actors while leaving `in-actor-agent` actors running.
- **Tool proxy and KV duration hints**: Incoming `POST /v1alpha/tools/exec` requests validate standardized headers, serialize safely behind any in-flight suspend or pre-warm RPC, forward exact headers and payloads to `atenet-router`, and notify `llm-d` with `ACTING` plus `tool_duration_hint_ms` asynchronously.
- **Central dual-plane idle inferrer**: After `--idle-timeout` with no active LLM or tool work, a single timer suspends the Substrate actor via `ateapi` and posts `IDLE` to `llm-d` so both planes transition together.

```mermaid
flowchart LR
	Client["Agent Client"] -->|"POST /v1alpha/tools/exec + Headers"| Orch["substrate-orchestrator"]
	LLMD["llm-d"] -.->|"ZMQ PUB session.events"| Orch
	Orch -->|"POST /v1alpha/sessions/{id}/state"| LLMD
	Orch -->|"Reverse proxy (direct mTLS or router-forwarder)"| Aterouter["atenet-router"]
	Orch -->|"gRPC Create / Resume / Suspend / Delete"| AteAPI["ateapi (api.ate-system.svc:443)"]
```

### Repository layout

- `pkg/protocol`: Standardized HTTP headers, lifecycle enums, ZMQ `SessionEvent`, `SessionStateUpdateRequest`, `ToolExecRequest`, and boundary validators.
- `pkg/clock`: Scalable `VirtualClock` (`Scale=1.0` in production, accelerated scaling in tests).
- `pkg/substrate`: `go.ate.dev/substrate v1.0.0` TLS gRPC `ATEClient` (with rotating ServiceAccount Bearer tokens, `context.WithoutCancel` actor cleanup, and live active, resuming, and suspended accounting), `ATEHTTPBridge`, rotating pod-certificate mTLS transport, and allowlisted `ForwarderHandler`.
- `pkg/orchestrator`: HTTP reverse proxy, pure-Go `zmq4` subscriber, single-flight suspend and pre-warm linearization, and dual-plane idle inferrer.
- `cmd/substrate-orchestrator`: Standalone orchestrator binary wiring the HTTP proxy, ZMQ subscriber, and optional in-process `ATEHTTPBridge`.
- `cmd/router-forwarder`: Optional scoped `ate-system/sa/ate-client` mTLS forwarder for environments that avoid modifying the `atenet-router` SPIFFE allowlist.
- `deploy/k8s`: Generic Kubernetes manifests for `substrate-orchestrator` and `router-forwarder`.

## Standardized HTTP headers

Every tool request sent to `POST /v1alpha/tools/exec` is validated at the boundary using these headers:

| Header | Required | Description |
| --- | --- | --- |
| `X-Session-Id` | Yes | Unique session identifier shared across `llm-d` and Agent Substrate. |
| `Ate-Target-Actor` | Yes (tool routes) | Target actor reference in `<atespace>/<actor>` format. |
| `X-Actor-Role` | Yes (tool routes) | Actor participation role: `tool-executor` or `in-actor-agent`. |
| `X-Tool-Duration-Hint-Ms` | No | Non-negative estimated tool duration in milliseconds forwarded to `llm-d` for KV tiering decisions. |

## ZMQ SUB event contract

`substrate-orchestrator` dials `--zmq-pub-addr` with a pure-Go `zmq4` `SUB` socket subscribed to topic `session.events`. Each event is a two-frame message: `[topic, json_payload]`.

| `event_type` | Key fields | Orchestrator reaction (`--optimize=true`) |
| --- | --- | --- |
| `REQUEST_ADMITTED` | `session_id`, `state`, `estimated_ttft_ms` | Cancels grace timers, marks session `RUNNING`, and suspends idle `tool-executor` actors when `estimated_ttft_ms > break_even_ttft_ms`. |
| `TOOL_CALL_DETECTED` | `session_id`, `state`, `tool_call_detected`, `tool_name` | Marks session `ACTING` and triggers single-flight async `ResumeActor` (linearized behind any in-flight suspend). |
| `TURN_COMPLETED` | `session_id`, `state`, `finish_reason` | Decrements in-flight LLM count; arms `--stop-grace` suspend timer for `tool-executor` actors when `finish_reason == "stop"`. |

## `llm-d` session-state update API

The orchestrator sends `POST {llmd-router-url}/v1alpha/sessions/{id}/state` with `X-Session-Id: {id}` and JSON body:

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

- `orchestrator-tool-proxy`: `ACTING` with `tool_duration_hint_ms` on tool arrival.
- `central-idle-inferrer`: `IDLE` after `--idle-timeout` with no active LLM or tool work.
- `orchestrator-delete`: `DELETED` on `DELETE /v1alpha/sessions/{id}`.

## Agent Substrate gRPC and `atenet-router` proxy

When `--ate-grpc-endpoint` is set, `substrate-orchestrator` dials `api.ate-system.svc:443` over TLS gRPC with `round_robin` balancing and per-RPC Bearer tokens re-read from `--ate-token-file` on every call. It mounts an in-process `ATEHTTPBridge` exposing actor lifecycle endpoints and live residency metrics on the same listener, and deletes all tracked actors on shutdown using `context.WithoutCancel`.

Tool traffic to `atenet-router` supports two modes:

1. **Direct mTLS**: Set `--aterouter-url=https://atenet-router.ate-system.svc:443` and `--aterouter-cert-file=/var/run/ate/credential-bundle.pem`. The transport reloads rotated pod certificates automatically and scopes mTLS strictly to the `atenet-router` host so plain HTTP calls to `llm-d` remain unaffected.
2. **Scoped forwarder**: Deploy `cmd/router-forwarder` inside `ate-system` under ServiceAccount `ate-client` with `--atespaces=<allowlist>`, then point `--aterouter-url` at the forwarder Service over plain HTTP. The forwarder enforces exact single-header `Ate-Target-Actor` allowlisting and forwards over rotating mTLS.

### Orchestrator HTTP endpoints

| Method and path | Description |
| --- | --- |
| `GET /healthz` | Liveness and readiness status (`{"ok": true, "optimize": ...}`). |
| `POST /v1alpha/tools/exec` | Validated tool reverse proxy to `atenet-router` with pre-warm join and `X-Orchestrator-Wake-Wait-Ms` response header. |
| `POST /v1alpha/sessions/{id}/bind` | Explicitly bind a session ID to `actor_id` (`<atespace>/<actor>`) and `actor_role`. |
| `GET /v1alpha/sessions/{id}` | Inspect tracked session state, actor state, and in-flight counters. |
| `DELETE /v1alpha/sessions/{id}` | Delete the bound Substrate actor and notify `llm-d` with `DELETED`. |
| `GET /v1alpha/metrics` | Orchestrator counters (`zmq_events_received`, `prewarm_triggers`, `ttft_suspends`, `stop_grace_suspends`, `idle_transitions`, `state_updates_sent`, `tools_proxied`). |
| `POST /v1alpha/actors` and `/v1alpha/actors/{atespace}/{actor}/{create,resume,suspend,delete}` | Mounted when `--ate-grpc-endpoint` is configured. |
| `GET /v1alpha/substrate/stats` | Live actor active, resuming, and suspended residency seconds and RPC counts (mounted with `--ate-grpc-endpoint`). |

## CLI flags

### `substrate-orchestrator`

| Flag | Default | Description |
| --- | --- | --- |
| `--listen` | `:8090` | HTTP listen address. |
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
| `--llmd-router-url` | `http://127.0.0.1:8080` | `llm-d` base URL for session-state updates. |
| `--zmq-pub-addr` | `tcp://127.0.0.1:5557` | `llm-d` ZMQ `PUB` endpoint to subscribe to. |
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

Run `substrate-orchestrator` locally against `llm-d` and Agent Substrate:

```bash
go run ./cmd/substrate-orchestrator \
	--listen=:8090 \
	--aterouter-url=https://atenet-router.ate-system.svc:443 \
	--aterouter-cert-file=/var/run/ate/credential-bundle.pem \
	--ate-grpc-endpoint=api.ate-system.svc:443 \
	--ate-ca-file=/var/run/ate/ca.crt \
	--ate-token-file=/var/run/ate/token \
	--llmd-router-url=http://127.0.0.1:8080 \
	--zmq-pub-addr=tcp://127.0.0.1:5557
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
