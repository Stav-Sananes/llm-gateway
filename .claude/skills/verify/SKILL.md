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
Without Docker only `tests/unit` passes. The rest start their own Postgres, Redis and Qdrant on random ports, and `deploy` runs helm in a container. Useful subsets: `uv run pytest -q tests/unit`, and for MCP work `uv run pytest -q tests/acceptance/test_mcp_gateway.py tests/acceptance/test_tenant_isolation.py tests/integration/test_mcp_upstreams.py`.

If the change touches a control on tool calls, also run `uv run python -m harness.scorecard`. It needs Docker, not the stack below. It plays attacks with every control on, then with only the tested one off, next to honest calls. Exit 0 means every row holds. Refused honest calls don't change the exit code, so read their count.

## 2. Start an isolated stack
The Compose project and the image tags are named after the folder `$V`, and Docker picks the gateway's port on `127.0.0.1`. No other port is published. For a second stack, set `GWVERIFY_DIR` to a folder with another name (lowercase letters, digits, `-`) in every shell. Stop if `docker compose ls -a` already lists the name and you did not start it. Never use `llm-gateway`, `gwload` or `gwsmoke`: they hold the user's data.

The override below drops Ollama, Qdrant and Jaeger, and serves the test MCP servers from `harness/fake_mcp.py`. They print each call with the tenant named in the gateway's signed token, but don't check the token. New tools are trusted on first sight, because nobody is there to approve them.
```bash
V="${GWVERIFY_DIR:-/tmp/gwverify}"; mkdir -p "$V"
cat > "$V/verify.yaml" <<'YAML'
x-mcp: &mcp
  image: &fake_image "llm-gateway-fake-llm:${COMPOSE_PROJECT_NAME}"
  depends_on: [fake-llm]
  healthcheck: {test: ["CMD", "python", "-c", "import socket; socket.create_connection(('localhost', 8000))"], interval: 2s, retries: 15}
  command:
    - python
    - -c
    - |
      import contextvars, jwt, os, uvicorn; from harness import fake_mcp
      tenant = contextvars.ContextVar("tenant", default="NO TENANT")
      class Printed(list):
          def append(self, call): print("UPSTREAM GOT", call, "for", tenant.get(), flush=True)
      app = getattr(fake_mcp, f"create_fake_{os.environ['KIND']}_server")(fake_mcp.McpCallLog(Printed()))
      async def as_localhost(scope, receive, send):  # the MCP SDK answers 421 to any other Host
          kept = [h for h in scope.get("headers", []) if h[0] != b"host"]
          if token := dict(kept).get(b"authorization", b"").decode().removeprefix("Bearer "):
              tenant.set(jwt.decode(token, options={"verify_signature": False})["tenant_name"])
          await app({**scope, "headers": [*kept, (b"host", b"localhost:8000")]}, receive, send)
      uvicorn.run(as_localhost, host="0.0.0.0", port=8000)
services:
  gateway:
    image: &gateway_image "llm-gateway:${COMPOSE_PROJECT_NAME}"
    ports: !override ["127.0.0.1::8080"]
    environment:
      GATEWAY_TRACING_ENABLED: "false"
      GATEWAY_MCP_SERVERS: '{"sql": "http://sql-mcp:8000/mcp", "fs": "http://fs-mcp:8000/mcp"}'
      GATEWAY_TOOL_FIRST_SIGHT: ${FIRST_SIGHT:-trust}
      GATEWAY_UPSTREAM_TOKEN_PRIVATE_KEY: ${UPSTREAM_KEY}
    depends_on: !override {migrate: {condition: service_completed_successfully}, redis: &healthy {condition: service_healthy}, fake-llm: *healthy, sql-mcp: *healthy, fs-mcp: *healthy}
  migrate: {image: *gateway_image}
  usage-worker: {image: *gateway_image}
  fake-llm: {image: *fake_image, environment: {FAKE_LLM_TOKEN_DELAY_S: "0.1"}}
  sql-mcp: {<<: *mcp, environment: {KIND: sql}}
  fs-mcp: {<<: *mcp, environment: {KIND: fs}}
  postgres: {ports: !reset []}
  redis: {ports: !reset []}
YAML
openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$V/upstream-key.pem"
cat > "$V/env.sh" <<'SH'
[ -n "$ZSH_VERSION" ] && setopt interactive_comments    # so pasted "# notes" are ignored
CHAT='{"model":"fake","stream":true,"messages":[{"role":"user","content":"hi"}]}'
SELECT='{"sql":"SELECT * FROM analytics.orders"}'
A=$(cat "$V/key-a" 2>/dev/null); B=$(cat "$V/key-b" 2>/dev/null)
dc() { UPSTREAM_KEY="$(cat "$V/upstream-key.pem")" docker compose -p "$(basename "$V")" -f compose.yaml -f load/compose.load.yaml -f "$V/verify.yaml" "$@"; }
up() { dc up -d --wait --wait-timeout 180 "$@" gateway usage-worker && find_url; }
find_url() { URL="http://$(dc port gateway 8080)"; }    # a new port each time the gateway starts
gw() { dc exec -T gateway llm-gateway "$@" </dev/null; }    # the admin CLI, inside the container
sql() { dc exec -T postgres psql -U gateway -d gateway -tAc "$1" </dev/null; }
post() { curl -sS -N -w '\nHTTP %{http_code} in %{time_total}s\n' "$URL$1" -H "Authorization: Bearer $2" -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' -d "$3" "${@:4}"; }
tool() { post /mcp "$1" "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"$2\",\"arguments\":$3}}" "${@:4}"; }
find_url 2>/dev/null    # fails quietly before the first `up`
SH
. "$V/env.sh"
up --build
for t in a b; do gw admin create-tenant "tenant-$t"; gw admin create-key "tenant-$t" > "$V/key-$t"; done
. "$V/env.sh"    # again, to load the two keys as $A and $B
```
The first build prints "pull access denied" for the two images. That is harmless: it then builds them. The blocks below use these helpers. In every new shell, first run `V="${GWVERIFY_DIR:-/tmp/gwverify}"; . "$V/env.sh"`. After a code change, run `up --build` again.

## 3. Healthy requests
```bash
post /v1/chat/completions "$A" "$CHAT"    # 200, "token0" to "token19" over 2 s, then data: [DONE]
post /mcp "$A" '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'    # 200, sql__query and three fs__ tools
tool "$A" sql__query "$SELECT"    # 200, "isError":false, a row with 42
tool "$A" sql__query '{"sql":"DROP TABLE analytics.orders"}'    # 200, "isError":true, "Denied by policy"
tool "$A" fs__move_file '{"source":"/sandbox/a","destination":"/sandbox/b"}' & sleep 2    # held for a person
gw approvals approve --yes --by me "$(sql "SELECT id FROM approvals WHERE status = 'pending'")"; wait    # then 200, "moved"
```
A refused or failed tool call is still HTTP 200: read `isError` and the text, not the status. For the real MCP client, copy `mcp()` in `tests/acceptance/test_mcp_gateway.py`.

## 4. Where to look
```bash
dc logs gateway    # each request, and warnings for failed tool calls
dc logs sql-mcp fs-mcp    # one "UPSTREAM GOT ... for tenant-a" line per call that got past the gateway
sql "SELECT t.name, e.seq, e.payload FROM audit_events e JOIN tenants t ON t.id = e.tenant_id ORDER BY 1, 2"
gw audit verify tenant-a    # "ok: N records, head ..."
sql "SELECT t.name, u.outcome, u.completion_tokens, u.charged_tokens FROM usage_events u JOIN tenants t ON t.id = u.tenant_id"
```

## 5. Attacks that matter here
```bash
# Another tenant: B's call must reach the server as tenant-b, and land on B's audit chain only (section 4).
tool "$B" sql__query "$SELECT"; dc logs --tail 20 sql-mcp | grep GOT
# A flood: the MCP rate limit refuses part of A's calls (a count above 0), and B is still served.
for i in {1..150}; do tool "$A" sql__query "$SELECT"; done | grep -c "Rate limit reached"; tool "$B" sql__query "$SELECT"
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
`dc pause X` and `dc unpause X` freeze a dependency instead. That fails more slowly, once the `*_timeout_s` settings in `src/llm_gateway/config.py` run out.

## 6. Tear down
```bash
dc down -v
docker image rm "llm-gateway:$(basename "$V")" "llm-gateway-fake-llm:$(basename "$V")"
docker compose ls -a    # must not list your project
rm -r "$V"
```

## Traps
- Never copy `.venv` to another folder. Its editable install keeps the absolute path of the original `src`, so tests there check the wrong code. Run `uv sync --locked` in the new folder.
- Plain `docker compose up`, `load/run.sh` and `chaos/run.py` publish 8080, 5433, 6379 and others, and clash with a running dev stack. They also use `llm-gateway:dev`, the tag of the user's own stack, and the two scripts rebuild it.
- The stack lifts the chat rate limit and the token budget (`load/compose.load.yaml`) and turns the semantic cache off. To test those, set them in `verify.yaml`. The MCP rate limit and the per-tenant shares keep their defaults, so many quick tool calls meet them.
- To test the review of new tools, run `export FIRST_SIGHT=hold` before the first `up`, because a trusted tool stays trusted. Call a tool, then use `gw tools list`, `gw tools diff TOOL`, `gw tools approve TOOL HASH --by me`.
