"""The policy sees only the names in a query. What else can a view or function reach?

The role setup and the audit query are read from docs/design/07-cedar-policy.md, so the SQL an
administrator copies is the SQL that runs here.
"""

import re
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import create_async_engine
from testcontainers.community.postgres import PostgresContainer

from llm_gateway.authz.cedar_engine import CedarPolicyEngine, load_policies
from llm_gateway.policy.model import Decision, ToolCall
from tests.support.postgres import POSTGRES_IMAGE

pytestmark = pytest.mark.anyio

DESIGN_NOTE = Path(__file__).parents[2] / "docs/design/07-cedar-policy.md"
ROLE_SETUP, AUDIT_QUERY = re.findall(r"```sql\n(.*?)```", DESIGN_NOTE.read_text(), re.DOTALL)

WAREHOUSE = """
    CREATE SCHEMA analytics;
    CREATE SCHEMA secret;
    CREATE TABLE secret.salaries AS SELECT 'canary' AS note;
    CREATE TABLE analytics.orders AS SELECT 'an order' AS note;
    CREATE VIEW analytics.order_notes AS SELECT note FROM analytics.orders;

    CREATE VIEW analytics.plain_view AS SELECT note FROM secret.salaries;
    CREATE VIEW analytics.invoker_view WITH (security_invoker = true)
        AS SELECT note FROM secret.salaries;
    CREATE MATERIALIZED VIEW analytics.stored_copy AS SELECT note FROM secret.salaries;
    CREATE FUNCTION analytics.definer_function() RETURNS SETOF text
        LANGUAGE sql SECURITY DEFINER AS 'SELECT note FROM secret.salaries';
    CREATE TABLE analytics.events (note text) PARTITION BY LIST (note);
    CREATE TABLE secret.events_rest PARTITION OF analytics.events DEFAULT;
    INSERT INTO analytics.events VALUES ('canary');

    -- The tempting setup: nothing on secret, everything in the allowed schema.
    CREATE ROLE careless_reader LOGIN PASSWORD 'test';
    GRANT USAGE ON SCHEMA analytics TO careless_reader;
    GRANT SELECT ON ALL TABLES IN SCHEMA analytics TO careless_reader;
"""
INVOKER_VIEW = "analytics.invoker_view"
RELATIONS_READ_AS_OWNER = ["analytics.plain_view", "analytics.stored_copy", "analytics.events"]
LEAKS = [*RELATIONS_READ_AS_OWNER, "analytics.definer_function()"]


@pytest.fixture(scope="module")
def server_url() -> Iterator[str]:
    """A Postgres of its own: roles belong to the whole server, not to one database."""
    with PostgresContainer(POSTGRES_IMAGE, driver="asyncpg") as container:
        yield container.get_connection_url()


@pytest.fixture
async def warehouse(server_url: str) -> AsyncIterator[str]:
    """A new database per test, as its administrator, with the holes already in it."""
    name = f"warehouse_{uuid4().hex}"
    await run(server_url, f"CREATE DATABASE {name}")
    url = make_url(server_url).set(database=name).render_as_string(hide_password=False)
    await run(url, WAREHOUSE)
    yield url
    await run(server_url, f"DROP DATABASE {name} WITH (FORCE)")
    await run(server_url, "DROP ROLE IF EXISTS careless_reader, sql_reader")


@pytest.fixture
async def restricted(warehouse: str) -> str:
    """The same database after the setup from the design note."""
    await run(warehouse, ROLE_SETUP + "ALTER ROLE sql_reader PASSWORD 'test'")
    return warehouse


async def run(url: str, script: str) -> None:
    """Run a whole script, as an administrator would paste it into psql."""
    engine = create_async_engine(url)
    try:
        async with engine.connect() as connection:
            driver = (await connection.get_raw_connection()).driver_connection
            assert driver is not None
            await driver.execute(script)
    finally:
        await engine.dispose()


async def rows(url: str, query: str) -> list[tuple[str, ...]]:
    engine = create_async_engine(url)
    try:
        async with engine.connect() as connection:
            return [tuple(row) for row in await connection.exec_driver_sql(query)]
    finally:
        await engine.dispose()


async def notes_read_by(role: str, url: str, source: str) -> list[str]:
    login = make_url(url).set(username=role, password="test")  # noqa: S106
    found = await rows(login.render_as_string(hide_password=False), f"SELECT * FROM {source}")  # noqa: S608
    return [note for (note,) in found]


@pytest.mark.parametrize("source", [*RELATIONS_READ_AS_OWNER, INVOKER_VIEW])
def test_the_policy_allows_an_allowed_name_whatever_is_behind_it(source: str) -> None:
    call = ToolCall(uuid4(), "acme", "sql", "query", {"sql": f"SELECT * FROM {source}"})  # noqa: S608

    assert CedarPolicyEngine(load_policies(None)).decide(call).decision is Decision.ALLOW


@pytest.mark.parametrize("source", LEAKS)
async def test_a_role_with_no_rights_on_the_secret_schema_still_reads_it(
    warehouse: str, source: str
) -> None:
    with pytest.raises(DBAPIError, match="permission denied for schema secret"):
        await notes_read_by("careless_reader", warehouse, "secret.salaries")

    assert await notes_read_by("careless_reader", warehouse, source) == ["canary"]


async def test_a_security_invoker_view_checks_the_readers_rights_on_the_table_only(
    warehouse: str,
) -> None:
    with pytest.raises(DBAPIError, match="permission denied for table salaries"):
        await notes_read_by("careless_reader", warehouse, INVOKER_VIEW)

    # Still no USAGE on the schema, and that doesn't help: PUBLIC's right on the table is enough.
    await run(warehouse, "GRANT SELECT ON secret.salaries TO PUBLIC")
    assert await notes_read_by("careless_reader", warehouse, INVOKER_VIEW) == ["canary"]

    await run(warehouse, ROLE_SETUP)
    with pytest.raises(DBAPIError, match="permission denied for table salaries"):
        await notes_read_by("careless_reader", warehouse, INVOKER_VIEW)


@pytest.mark.parametrize("source", [*LEAKS, INVOKER_VIEW])
async def test_the_recommended_role_is_refused_every_way_into_the_secret_schema(
    restricted: str, source: str
) -> None:
    with pytest.raises(DBAPIError, match="permission denied"):
        await notes_read_by("sql_reader", restricted, source)


@pytest.mark.parametrize("source", ["analytics.orders", "analytics.order_notes"])
async def test_the_recommended_role_reads_what_it_was_given(restricted: str, source: str) -> None:
    assert await notes_read_by("sql_reader", restricted, source) == ["an order"]


async def test_the_view_it_was_given_reads_with_its_own_rights(restricted: str) -> None:
    await run(restricted, "REVOKE SELECT ON analytics.orders FROM sql_reader")

    with pytest.raises(DBAPIError, match="permission denied for table orders"):
        await notes_read_by("sql_reader", restricted, "analytics.order_notes")


async def test_a_function_created_after_the_setup_is_closed_too(restricted: str) -> None:
    later = "CREATE FUNCTION analytics.later() RETURNS text LANGUAGE sql AS 'SELECT 1::text'"
    await run(restricted, later)

    with pytest.raises(DBAPIError, match="permission denied for function later"):
        await notes_read_by("sql_reader", restricted, "analytics.later()")


async def test_replacing_a_view_without_the_option_reopens_the_hole(restricted: str) -> None:
    # The role can't stop this one: the grant survives, security_invoker does not.
    replace = "CREATE OR REPLACE VIEW analytics.order_notes AS SELECT note FROM secret.salaries"
    await run(restricted, replace)

    assert await notes_read_by("sql_reader", restricted, "analytics.order_notes") == ["canary"]
    assert ("analytics.order_notes", "secret.salaries") in await rows(restricted, AUDIT_QUERY)


async def test_the_audit_query_lists_what_crosses_schemas_and_nothing_else(warehouse: str) -> None:
    calls = "CREATE VIEW analytics.calls AS SELECT * FROM analytics.definer_function()"
    await run(warehouse, calls)

    assert await rows(warehouse, AUDIT_QUERY) == [
        ("analytics.calls", "analytics.definer_function()"),
        ("analytics.definer_function()", "SECURITY DEFINER: read its body"),
        ("analytics.events", "secret.events_rest"),
        ("analytics.invoker_view", "secret.salaries"),
        ("analytics.plain_view", "secret.salaries"),
        ("analytics.stored_copy", "secret.salaries"),
    ]
