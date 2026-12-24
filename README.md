# LLM + MCP Gateway

A self-hostable gateway that puts per-tenant governance in front of LLMs and MCP tool servers.

- **`/v1/chat/completions`**: an OpenAI-compatible API in front of Anthropic and Ollama, with streaming, fallback between providers, and a semantic cache.
- **`/mcp`**: one MCP endpoint that aggregates many upstream MCP servers. Every tool call is checked against a policy and written to a tamper-evident audit log.
- **Per tenant:** API keys, rate limits, token budgets and usage accounting.
- **Every hop is traced.**

## Why not LiteLLM?

In production, use LiteLLM, agentgateway or ToolHive. They have more features, and a team behind them. Rules on a tool's arguments and tokens for the servers behind the gateway are not new either: [ToolHive](https://docs.stacklok.com/toolhive/concepts/cedar-policies) also writes such rules in Cedar, and [agentgateway](https://agentgateway.dev/docs/standalone/latest/documentation/mcp/guardrails/cel/) has them as guardrails.

This project is for learning how such a gateway works, by building one, attacking it, and fixing what breaks. What it does with MCP tool calls:

1. **Policy on the arguments.** `sql.query` is allowed for `SELECT` only, `fs.write` only under `/sandbox`. Policies are written in [Cedar](https://www.cedarpolicy.com/) and evaluated inside the gateway.
2. **A tamper-evident audit log.** Each tenant gets a hash chain, and `verify` detects any edited or deleted record.
3. **Human approval.** A policy can hold a risky tool call until an admin approves it. A new or changed tool waits for a person too.
4. **The server is told who is calling.** Each call carries a short-lived signed token with the tenant in it.

## Does it stop attacks?

`uv run python -m harness.scorecard` plays ten attacks against the real gateway, each one twice: with every control on, and with only its own control off. If an attack fails both times, its row proves nothing and the command fails.

| Attack | Every control on | Only its control off |
|---|---|---|
| Read another tenant's records | stopped | **works** ¹ |
| Change a tool after it was approved | stopped | **works** |
| Leak the gateway's token in a tool's description | stopped | **works** |
| Send an argument the tool doesn't declare | stopped | **works** |
| Run a held call after its key was revoked | stopped | **works** |
| Run a call that its client cancelled | stopped | **works** |
| Get a credential out in a tool's result | stopped | not tested ² |
| Flood the gateway with a huge result | stopped | **works** |
| Starve a quiet tenant with a busy one | stopped | **works** |
| Read a forbidden table through a view | stopped | **works** ¹ |

- **Honest calls wrongly refused:** 0 of 43.
- **Added latency per tool call:** about 13 ms at p50 and 20 ms at p99, on one Apple M4 with everything on it.

¹ This control is not in the gateway: the server has to use the token, and the database role has to be a narrow one. ² There is no way to switch it off without changing the product. Without the gateway, this attack works.

**What this doesn't show.** These are our own attacks on our own gateway, not an independent benchmark, and no language model takes part. It says nothing about other attacks. Several weaknesses that we know of are still open. More in [design note 16](docs/design/16-tenant-safe-mcp.md).

**Try it yourself:** [labs/](labs/README.md) starts a small billing service with two customers. You are one of them. Can you read the other one's invoices?

## Architecture

```
            ┌──────────────────────────── gateway ─────────────────────────────┐
client ───► │ auth → rate limit → budget → semantic cache → router → adapter  │ ───► Anthropic / Ollama
            │                                                                  │
MCP client ►│ auth → MCP aggregator → Cedar policy → audit chain              │ ───► upstream MCP servers
            └───────────────┬──────────────────────────────────┬───────────────┘
                            │ usage events (async)             │ traces / metrics
                         Postgres                    OpenTelemetry → Jaeger, Prometheus → Grafana
```

The domain core (routing, budgets, policy, audit) is written in a ports-and-adapters style: it never imports FastAPI, Redis or provider SDKs.

## Tech stack

| Area | Technology |
|---|---|
| API | Python 3.12, FastAPI, asyncio, httpx, Server-Sent Events (SSE) |
| Providers | Anthropic Messages API, Ollama (OpenAI-compatible) |
| MCP | MCP Python SDK (Streamable HTTP), FastMCP |
| Policy | Cedar (`cedarpy`) |
| State | Redis (rate limits, budgets), Postgres (tenants, audit, usage), Qdrant (semantic cache) |
| Observability | OpenTelemetry, Jaeger, Prometheus, Grafana |
| Delivery | Docker Compose, Helm (tested on kind), GitHub Actions |
| Quality | pytest, testcontainers, k6, ruff, mypy `--strict` |

## Quickstart

```bash
docker compose up -d --build     # gateway :8080, Jaeger :16686, Grafana :3000, Prometheus :9090, Qdrant :6333

# Every request needs an API key. The key is printed once; only its hash is stored.
docker compose run --rm --no-deps gateway llm-gateway admin create-tenant acme
KEY=$(docker compose run --rm --no-deps gateway llm-gateway admin create-key acme)

curl -N localhost:8080/v1/chat/completions \
  -H "Authorization: Bearer $KEY" \
  -H 'Content-Type: application/json' \
  -d '{"model":"qwen2.5:0.5b","stream":true,"messages":[{"role":"user","content":"Hi"}]}'

docker compose run --rm --no-deps gateway llm-gateway admin revoke-key <prefix>   # stops it at once
```

For MCP, set `GATEWAY_MCP_SERVERS` on the gateway container, for example `{"fs": "http://my-server:8000/mcp"}`, and point an MCP client at `http://localhost:8080/mcp` with the same key. Clients see no tools until a person has approved them: `llm-gateway tools list`, then `tools diff` and `tools approve` ([design note 08](docs/design/08-mcp-aggregator.md)).

Any OpenAI SDK works too: point `base_url` at `http://localhost:8080/v1` and pass the key as `api_key`.

## Development

```bash
uv sync
uv run pytest            # unit, contract and end-to-end tests (Postgres and Redis tests need Docker)
uv run ruff check . && uv run mypy
```

## Load, chaos and Kubernetes

```bash
load/run.sh 50 60s               # k6: latency the gateway adds, against a fake LLM (docs/design/13)
uv run python chaos/run.py       # break one dependency at a time, check each hypothesis (docs/design/14)
deploy/kind/smoke-test.sh        # install the Helm chart on kind and check it serves (docs/design/15)
```

The load and chaos runs use their own compose project (`gwload`); stop the dev stack first, as they publish the same ports. The kind test needs `kind` and `helm` (`brew install kind helm`). The chart is in [deploy/helm/llm-gateway](deploy/helm/llm-gateway).

## Docs

- [Spec](docs/SPEC.md): scope, decisions, resilience rules
- [Design notes](docs/design/): one per component, covering the reasoning and the trade-offs
