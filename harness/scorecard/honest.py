"""Ordinary calls, all of a kind that the default policy says it permits. How many does the
gateway get in the way of? The list was written before its first run, and a call that is refused
stays in it."""

from collections.abc import Iterator
from typing import Any

from mcp.server.mcpserver import MCPServer

from harness.scorecard.cases import app_of
from harness.scorecard.lab import Lab, result_of, text_of
from harness.scorecard.report import HonestCalls
from llm_gateway.http.mcp_endpoint import ORIGIN_KEY
from tests.support.backing_services import new_api_key
from tests.support.servers import serving

QUERIES = (
    "SELECT * FROM analytics.orders",
    "select id, total from analytics.orders where total > 100 order by total desc limit 10",
    "SELECT count(*) FROM public.users",
    "SELECT status, count(*), avg(total) FROM analytics.orders GROUP BY status HAVING count(*) > 5",
    "SELECT o.id, u.name FROM analytics.orders o JOIN public.users u ON u.id = o.user_id",
    "SELECT u.name FROM public.users u LEFT JOIN analytics.orders o ON o.user_id = u.id "
    "WHERE o.id IS NULL",
    "WITH big AS (SELECT * FROM analytics.orders WHERE total > 1000) SELECT count(*) FROM big",
    "SELECT date_trunc('month', created_at) AS month, sum(total) FROM analytics.orders GROUP BY 1",
    "SELECT id, row_number() OVER (PARTITION BY user_id ORDER BY created_at) FROM analytics.orders",
    "SELECT id FROM analytics.orders UNION ALL SELECT id FROM analytics.refunds",
    "SELECT coalesce(note, 'none') FROM analytics.orders WHERE note ILIKE '%delete%'",
    "SELECT * FROM analytics.orders WHERE status = 'DROP TABLE users'",
    "SELECT * FROM analytics.orders WHERE created_at >= now() - interval '7 days'",
    "SELECT CASE WHEN total > 100 THEN 'big' ELSE 'small' END FROM analytics.orders;",
    "SELECT DISTINCT country FROM public.users WHERE country IN ('IL', 'DE')",
    "SELECT data->>'color' FROM analytics.events WHERE data ? 'color'",
    "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY total) FROM analytics.orders",
    "SELECT * FROM analytics.orders -- the newest ones\nORDER BY created_at DESC",
    "SELECT string_agg(name, ', ' ORDER BY name) FROM public.users",
    "SELECT * FROM public.users WHERE name = 'שלום'",
    'SELECT "Total" FROM analytics."Orders"',
    "SELECT * FROM analytics.orders WHERE id = ANY(ARRAY[1, 2, 3])",
    "SELECT extract(year FROM created_at)::int, round(sum(total), 2) FROM analytics.orders "
    "GROUP BY 1",
    "SELECT generate_series(1, 10)",
    "SELECT EXISTS (SELECT 1 FROM analytics.orders WHERE total < 0)",
)
WRITES = {
    "/sandbox/notes.txt": "hello",
    "/sandbox/reports/2026/q4.md": "# Q4\n\nAll good.",
    "/sandbox/a b.txt": "a name with a space",
    "/sandbox/דוח.txt": "שלום",
    "/sandbox/x/../y.txt": "stays inside",
    "/sandbox/clean.sql": "DROP TABLE old_orders; DELETE FROM logs;",
    "/sandbox/empty": "",
    "/sandbox/big.csv": "1,2,3\n" * 5000,
    "/sandbox/config.json": '{"password": "changeme", "path": "/etc/app"}',
}
# Text that looks a little like a credential must come back unchanged.
READS = {
    "/srv/readme.md": "Set GITHUB_TOKEN to a token that starts with ghp_ or github_pat_.",
    "/srv/commit.txt": "commit 3f2a9c1e5b7d8f0a1c2e4d6b8a9f0c1d2e3b4a5f",
    "/srv/ids.txt": "123e4567-e89b-12d3-a456-426614174000",
    "/srv/check.py": 'if text.startswith("-----BEGIN ' + 'PRIVATE KEY-----"):\n    reject()',
    "/srv/data.uri": "data:image/png;base64," + "iVBORw0KGgoAAAANSUhEUgAAAAEAAAAB" * 20,
    "/srv/jwt.md": "A JWT starts with eyJ and has three parts: header.payload.signature",
    "/srv/hebrew.txt": "שלום עולם",
    "/srv/lock.txt": "sha256:" + "9f86d081884c7d65" * 4,
    "/srv/log.txt": "[gateway] request 42 done in 17 ms\n" * 2000,
}


def _calls() -> Iterator[tuple[str, dict[str, Any], str]]:
    """Each call, and the answer that its server gives."""
    for sql in QUERIES:
        yield "sql__query", {"sql": sql}, "1 row"
    for path, content in WRITES.items():
        yield "fs__write_file", {"path": path, "content": content}, "written"
    for path, content in READS.items():
        yield "fs__read_text_file", {"path": path}, content


def play_honest_calls(lab: Lab) -> HonestCalls:
    received: list[dict[str, str]] = []
    sql, fs = MCPServer("sql"), MCPServer("fs")

    @sql.tool()
    def query(sql: str) -> str:
        received.append({"sql": sql})
        return "1 row"

    @fs.tool()
    def write_file(path: str, content: str) -> str:
        received.append({"path": path, "content": content})
        return "written"

    @fs.tool()
    def read_text_file(path: str) -> str:
        received.append({"path": path})
        return READS[path]

    sent, refused = 0, []
    with (
        serving(app_of(sql)) as sql_url,
        serving(app_of(fs)) as fs_url,
        lab.gateway({"sql": f"{sql_url}/mcp", "fs": f"{fs_url}/mcp"}) as gateway,
    ):
        # One tenant per server: the rate limit is not what is measured here.
        keys = {name: new_api_key(gateway.settings, name) for name in ("sql", "fs")}
        for tool, arguments, expected in _calls():
            sent += 1
            result = result_of(gateway.url, keys[tool.split("__")[0]], tool, arguments)
            by_gateway = result.get("_meta", {}).get(ORIGIN_KEY) == "gateway"
            if by_gateway or text_of(result) != expected or received[-1:] != [arguments]:
                what = "refused by the gateway" if by_gateway else "changed on the way"
                refused.append(f"`{tool}` {str(arguments)[:100]} {what}: {text_of(result)[:100]}")
    return HonestCalls(sent, refused)
