# Othello

> **Every agent speaks. You decide what’s heard.**

**Othello** is a lean, open-source (Apache-2.0) **OpenTelemetry proxy for AI agents** written in Go. It ingests native OTLP (**gRPC `:4317`** and **HTTP `:4318`**) from:

- **Claude Code** (`claude_code.*` events, metrics, skills, MCP tools, permission decisions)
- **OpenAI Codex CLI** (`codex.*`, `codex_cli_rs` turns, tokens, TTFT, tool results)
- **OTel GenAI & MCP Agents** (`gen_ai.*`, `mcp.*`, `gemini_cli.*` — LangGraph, OpenAI Agents SDK, Vercel AI SDK, PydanticAI, MCP servers)

Forward **raw, untouched OTLP** to multiple backends, or normalize into one **`ai.*`** stream to filter (by source, MCP server, specific tool, skill, or user), estimate missing costs, scrub prompts & secrets (`strip_prompts`, `strip_tool_content`, `anonymize_user`, `mask_patterns`), and fan out to pluggable sinks.

---

## Install

### Shell Script (macOS & Linux — SHA-256 verified)
```bash
curl -fsSL https://raw.githubusercontent.com/lostproperty/othello/main/install.sh | sh
```

### Go Install
```bash
go install github.com/lostproperty/othello/cmd/othello@latest
```

### Docker
```bash
docker run -p 4317:4317 -p 4318:4318 -p 4319:4319 \
  -v $(pwd)/othello.example.yaml:/etc/othello/othello.yaml \
  ghcr.io/lostproperty/othello:latest serve -c /etc/othello/othello.yaml
```

### 1-Click Cloud Deploy

[![Deploy on Railway](https://railway.com/button.svg)](https://railway.com/new/github/lostproperty/othello)
[![Deploy to Render](https://render.com/images/deploy-to-render-button.svg)](https://render.com/deploy?repo=https://github.com/lostproperty/othello)

When `$PORT` is set (automatic on Railway, Render, Fly.io, and Cloud Run), Othello boots in **single-port HTTP mode**, serving OTLP/HTTP (`/v1/traces`, `/v1/logs`, `/v1/metrics`) and the read-only Control API (`/healthz`, `/v1/stats`, `/v1/tap`, `/metrics`) on `:$PORT`.

| Cloud Environment Variable | Purpose |
| :--- | :--- |
| `PORT` | Enables single-port HTTP mode on `:$PORT` |
| `OTHELLO_CONFIG_YAML` | Inline YAML configuration (no mounted volume required) |
| `OTHELLO_INGEST_TOKEN` | Requires `Authorization: Bearer <token>` on `/v1/traces`, `/v1/logs`, `/v1/metrics` |
| `OTHELLO_CONTROL_TOKEN` | Requires `Authorization: Bearer <token>` on `/v1/stats`, `/v1/tap`, `/metrics`, `/v1/config` |

---

## Sinks & Official Plugins

Core sinks ship in the lean `othello` binary; cloud & warehouse sinks live under [`plugins/`](plugins/README.md) with isolated `go.mod` files so core stays free of heavy SDKs:

| Sink | Kind | Use Case |
| :--- | :--- | :--- |
| **`otlp_grpc` / `otlp_http`** | Built-in | Raw passthrough or sanitized OTLP forwarding to Datadog, Honeycomb, Grafana, ClickHouse, OpenObserve, or Langfuse |
| **`webhook`** | Built-in | Normalized `AIEvent` JSON (with HMAC-SHA256) or custom `body_template` for Slack, Discord, and PagerDuty |
| **`jsonl_batch`** | Built-in | Hive-partitioned `.jsonl.gz` batches (`source=.../dt=.../hr=...`) on local disk |
| **`exec`** | Built-in | Zero-dependency subprocess bridge — pipes NDJSON `AIEvent`s to `stdin` of any script or CLI |
| **`stdout`** | Built-in | Local NDJSON debugging stream |
| **`s3`** | Official plugin | Hive-partitioned `.jsonl.gz` uploads to Amazon S3, Cloudflare R2, and MinIO |
| **`sns`** | Official plugin | AWS SNS publisher with `ai.*` `MessageAttributes` & FIFO `session_id` grouping |
| **`kafka`** | Official plugin | Pure-Go Kafka / Redpanda producer keyed by `session_id` (SASL/SCRAM/TLS) |
| **`snowflake`** | Official plugin | Zero-CGO Snowflake SQL REST API v2 loader (Key-Pair JWT RS256 or PAT/OAuth) |
| **`othello-sink-<type>`** | Custom plugin | Drop any executable (Go, TypeScript/Bun, Python, Rust) into `./plugins/`, `~/.othello/plugins/`, or `$PATH` |

---

## Quick Start (Local)

```bash
# 1. Build & validate
make build
./bin/othello validate -c othello.example.yaml

# 2. Install any external plugins declared in othello.yaml
./bin/othello init -c othello.yaml
# Or install directly:
./bin/othello plugin install s3@v0.1.0
./bin/othello plugin install ./plugins/s3 --name s3 --local

# 3. Start Othello (OTLP gRPC :4317, HTTP :4318, Control API :4319)
./bin/othello serve -c othello.example.yaml

# 4. Point Claude Code or OpenAI Codex CLI at Othello
eval "$(./bin/othello setup claude-code)"
./bin/othello setup codex

# 5. Watch live normalized AI telemetry + routing decisions
./bin/othello tap
./bin/othello tap --source claude_code --event mcp_call
```

### Query Partitioned Bucket Dumps with DuckDB / Snowflake
```sql
SELECT source, tool_name, skill_name, mcp_server, COUNT(*) AS uses, SUM(cost_usd) AS est_cost
FROM read_json_auto('./data/ai-telemetry/**/*.jsonl.gz')
WHERE event_type IN ('tool_call', 'skill_usage', 'mcp_call')
GROUP BY ALL
ORDER BY uses DESC;
```

---

## Read-Only Control API (`127.0.0.1:4319`)

OSS Othello is strictly YAML-driven (hot-reloaded via file watch or `SIGHUP`) with a read-only Control API:

- `GET /healthz` / `GET /readyz`
- `GET /metrics` — Prometheus exposition format
- `GET /v1/stats` — JSON snapshot (per-subscriber, per-framework, top tools/skills/models)
- `GET /v1/subscribers` — List active subscribers
- `GET /v1/config` / `POST /v1/config/validate` / `POST /v1/dry-run`
- `GET /v1/tap` — Server-Sent Events (SSE) live stream of normalized AI events & routing decisions

External or private control planes (such as dynamic subscriber management & fleet sync) attach via the public `pkg/plugin.ControlPlane` interface without forking Othello.

---

## License

Apache-2.0 — see [LICENSE](LICENSE).
