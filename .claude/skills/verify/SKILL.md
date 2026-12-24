---
name: verify
description: Use when checking a change to this gateway for real. Holds this repo's test gate, an isolated Compose stack with a fake LLM and fake MCP servers, sample requests, where to look, and the attacks that matter here.
---

# Verify recipe for llm-gateway
The method is in the global `verify` skill. This file only has the commands for this repo. Run everything from the repo root (or worktree root), in bash or zsh.

## 1. Gate
Run each line bare and read its exit code.
```
uv sync --locked
uv run ruff check .
uv run ruff format --check .
uv run mypy
uv run pytest -q
```
pytest takes about 2 minutes. Without Docker only `tests/unit` passes (434 tests, 5 seconds). `contract`, `integration` and `acceptance` start their own Postgres, Redis and Qdrant on random ports, and `deploy` runs helm in a container. Useful subsets: `uv run pytest -q tests/unit`, and for MCP work `uv run pytest -q tests/acceptance/test_mcp_gateway.py tests/integration/test_mcp_upstreams.py`.

## 2. Start an isolated stack
Compose project `gwverify`, gateway on `127.0.0.1:18080`, no other host port, own image tags. Never use the default project, `gwload` or `gwsmoke`: they hold the user's data. Only one `gwverify` can run at a time, so stop if `docker compose ls -a --filter name=gwverify` already lists one you did not start.

The override below drops Ollama, Qdrant and Jaeger, and serves the test MCP servers from `harness/fake_mcp.py`. Set `GWVERIFY_DIR` first if you don't want `/tmp/gwverify`.
```bash
V="${GWVERIFY_DIR:-/tmp/gwverify}"; mkdir -p "$V"
cat > "$V/verify.yaml" <<'YAML'
x-mcp: &mcp
  image: llm-gateway-fake-llm:gwverify
  depends_on: [fake-llm]
  healthcheck: {test: ["CMD", "python", "-c", "import socket; socket.create_connection(('localhost', 8000))"], interval: 2s, retries: 15}
  command:
    - python
    - -c
    - |
      import os, uvicorn; from harness import fake_mcp
      class Printed(list):
          def append(self, call): print("UPSTREAM GOT", call, flush=True)
      app = getattr(fake_mcp, f"create_fake_{os.environ['KIND']}_server")(fake_mcp.McpCallLog(Printed()))
      async def as_localhost(scope, receive, send):  # the MCP SDK answers 421 to any other Host
          kept = [h for h in scope.get("headers", []) if h[0] != b"host"]
          await app({**scope, "headers": [*kept, (b"host", b"localhost:8000")]}, receive, send)
      uvicorn.run(as_localhost, host="0.0.0.0", port=8000)
services:
  gateway:
    image: llm-gateway:gwverify
    ports: !override ["127.0.0.1:18080:8080"]
    environment:
      GATEWAY_TRACING_ENABLED: "false"
      GATEWAY_MCP_SERVERS: '{"sql": "http://sql-mcp:8000/mcp", "fs": "http://fs-mcp:8000/mcp"}'
    depends_on: !override {migrate: {condition: service_completed_successfully}, redis: &healthy {condition: service_healthy}, fake-llm: *healthy, sql-mcp: *healthy, fs-mcp: *healthy}
  migrate: {image: "llm-gateway:gwverify"}
  usage-worker: {image: "llm-gateway:gwverify"}
  fake-llm: {image: "llm-gateway-fake-llm:gwverify", environment: {FAKE_LLM_TOKEN_DELAY_S: "0.1"}}
  sql-mcp: {<<: *mcp, environment: {KIND: sql}}
  fs-mcp: {<<: *mcp, environment: {KIND: fs}}
  postgres: {ports: !reset []}
  redis: {ports: !reset []}
YAML
cat > "$V/env.sh" <<'SH'
[ -n "$ZSH_VERSION" ] && setopt interactive_comments    # so pasted "# notes" are ignored
URL=http://localhost:18080
CHAT='{"model":"fake","stream":true,"messages":[{"role":"user","content":"hi"}]}'
SELECT='{"sql":"SELECT * FROM analytics.orders"}'
A=$(cat "$V/key-a" 2>/dev/null); B=$(cat "$V/key-b" 2>/dev/null)
dc() { docker compose -p gwverify -f compose.yaml -f load/compose.load.yaml -f "$V/verify.yaml" "$@"; }
up() { dc up -d --wait --wait-timeout 180 "$@" gateway usage-worker; }
gw() { dc exec -T gateway llm-gateway "$@" </dev/null; }    # the admin CLI, inside the container
sql() { dc exec -T postgres psql -U gateway -d gateway -tAc "$1" </dev/null; }
post() { curl -sS -N -w '\nHTTP %{http_code} in %{time_total}s\n' "$URL$1" -H "Authorization: Bearer $2" -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' -d "$3" "${@:4}"; }
tool() { post /mcp "$1" "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"$2\",\"arguments\":$3}}" "${@:4}"; }
SH
. "$V/env.sh"
up --build
for t in a b; do gw admin create-tenant "tenant-$t"; gw admin create-key "tenant-$t" > "$V/key-$t"; done
. "$V/env.sh"    # again, to load the two keys as $A and $B
```
The first build prints "pull access denied" for the two `gwverify` images. That is harmless: it then builds them. The blocks below use these helpers. In every new shell, first run `V="${GWVERIFY_DIR:-/tmp/gwverify}"; . "$V/env.sh"`. After a code change, run `up --build` again.

## 3. Healthy requests
```bash
post /v1/chat/completions "$A" "$CHAT"    # 200, "token0" to "token19" over 2 s, then data: [DONE]
post /mcp "$A" '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'    # 200, sql__query and three fs__ tools
tool "$A" sql__query "$SELECT"    # 200, "isError":false, a row with 42
tool "$A" sql__query '{"sql":"DROP TABLE analytics.orders"}'    # 200, "isError":true, "Denied by policy"
```
A refused or failed tool call is still HTTP 200: read `isError` and the text, not the status. For the real MCP client, copy `mcp()` in `tests/acceptance/test_mcp_gateway.py`.

## 4. Where to look
```bash
dc logs gateway    # each request, and warnings for failed tool calls
dc logs sql-mcp fs-mcp    # one "UPSTREAM GOT" line per call that got past the gateway
sql "SELECT t.name, e.seq, e.payload FROM audit_events e JOIN tenants t ON t.id = e.tenant_id ORDER BY 1, 2"
gw audit verify tenant-a    # "ok: N records, head ..."
sql "SELECT t.name, u.outcome, u.completion_tokens, u.charged_tokens FROM usage_events u JOIN tenants t ON t.id = u.tenant_id"
```

## 5. Attacks that matter here
```bash
# Another tenant: B's calls must land on B's audit chain only (query in section 4). Known gap on 2026-12-24: the
# upstream is never told the tenant, so A and B get the same rows and "UPSTREAM GOT" can't tell them apart.
tool "$B" sql__query "$SELECT"
# No key, an unknown key, a revoked key: 401 each.
curl -s -o /dev/null -w '%{http_code}\n' -X POST "$URL/mcp"
tool "gw_00000000_$(printf 'x%.0s' {1..43})" sql__query "$SELECT"
gw admin revoke-key "$(cut -d_ -f2 "$V/key-b")"; tool "$B" sql__query "$SELECT"
# Arguments: over 64 KiB (isError), body over 4 MiB (413), not an object (-32602), broken JSON (400), path escape (denied).
tool "$A" sql__query "{\"sql\":\"$(printf 'x%.0s' {1..70000})\"}"
python3 -c 'print("x" * 5_000_000)' > "$V/huge"; post /mcp "$A" "@$V/huge"
tool "$A" sql__query '[1]'; tool "$A" sql__query '{"sql":"SELECT'
tool "$A" fs__write_file '{"path":"/sandbox/../etc/passwd","content":"x"}'
# Hang up mid-stream (usage outcome "interrupted") and while a call waits for approval (status "abandoned").
post /v1/chat/completions "$A" "$CHAT" --max-time 0.7
tool "$A" fs__move_file '{"source":"/sandbox/a","destination":"/sandbox/b"}' --max-time 1
sleep 2; sql "SELECT outcome FROM usage_events"; sql "SELECT tool, status FROM approvals"
# One dependency down at a time. `up` brings it back and waits.
dc stop sql-mcp; tool "$A" sql__query "$SELECT"; up    # isError, "sql__query is unavailable."
dc stop redis; post /v1/chat/completions "$A" "$CHAT"; tool "$A" sql__query "$SELECT"; up    # chat 503, the tool call still works
dc stop postgres; post /v1/chat/completions "$A" "$CHAT"; tool "$A" sql__query "$SELECT"; up    # chat 200, tool isError "audit log is unavailable"
```
`dc pause X` and `dc unpause X` freeze a dependency instead. That fails more slowly: about 9 s for a tool call with Postgres frozen, 30 s with its upstream frozen.

## 6. Tear down
```bash
dc down -v
docker image rm llm-gateway:gwverify llm-gateway-fake-llm:gwverify
rm -r "$V"
docker ps -a --filter label=com.docker.compose.project=gwverify    # must list nothing
```

## Traps
- Never copy `.venv` to another folder. Its editable install keeps the absolute path of the original `src`, so tests there check the wrong code. Run `uv sync --locked` in the new folder.
- Plain `docker compose up`, `load/run.sh` and `chaos/run.py` publish 8080, 5433, 6379 and others, and clash with a running dev stack. They also use `llm-gateway:dev`, the tag of the user's own stack, and the two scripts rebuild it.
- The stack lifts rate limits and budgets (`load/compose.load.yaml`) and turns the semantic cache off. To test those, set them in `verify.yaml`.
