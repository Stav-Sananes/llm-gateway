"""How `llm-gateway serve` starts uvicorn: the settings that shape shutdown and keep-alive."""

import traceback
from typing import Any

import pytest
from pydantic import SecretStr

from llm_gateway import main
from llm_gateway.config import Settings
from tests.unit.test_upstream_jwt import new_private_pem


def test_serve_passes_the_shutdown_and_keep_alive_timeouts_to_uvicorn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    served: dict[str, Any] = {}
    monkeypatch.setattr(main, "build_app", lambda settings: "app")
    monkeypatch.setattr("uvicorn.run", lambda app, **kwargs: served.update(app=app, **kwargs))

    main.run(Settings(shutdown_timeout_s=33, keep_alive_timeout_s=90))

    assert served["timeout_graceful_shutdown"] == 33  # held approvals close first (12)
    assert served["timeout_keep_alive"] == 90  # above the proxy's idle timeout


def test_the_default_keep_alive_outlasts_a_proxy_s_60_second_idle_timeout() -> None:
    assert Settings().keep_alive_timeout_s > 60


SQL = {"sql": "http://sql/mcp"}


@pytest.mark.parametrize(
    ("servers", "key", "warnings"),
    [(SQL, None, 1), ({}, None, 0), (SQL, SecretStr(new_private_pem()), 0)],
)
def test_startup_warns_once_if_mcp_servers_will_not_be_told_the_tenant(
    servers: dict[str, str],
    key: SecretStr | None,
    warnings: int,
    caplog: pytest.LogCaptureFixture,
) -> None:
    main.build_app(Settings(mcp_servers=servers, upstream_token_private_key=key))

    assert caplog.text.count("GATEWAY_UPSTREAM_TOKEN_PRIVATE_KEY") == warnings


def test_a_malformed_signing_key_stops_startup_without_being_quoted() -> None:
    broken = new_private_pem().replace("-----END", "=broken=-----END")

    with pytest.raises(ValueError, match="GATEWAY_UPSTREAM_TOKEN_PRIVATE_KEY") as raised:
        main.build_app(Settings(upstream_token_private_key=SecretStr(broken)))

    shown = "".join(traceback.format_exception(raised.value))
    assert not any(line in shown for line in broken.splitlines()[1:-1])
