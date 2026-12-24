import pytest
from pydantic import ValidationError

from llm_gateway.config import Settings
from llm_gateway.tools.pinning import FirstSight


@pytest.mark.parametrize(
    "field",
    [
        "rate_limit_burst",
        "rate_limit_per_s",
        "mcp_rate_limit_burst",
        "mcp_rate_limit_per_s",
        "token_budget_per_day",
        "default_max_tokens",
    ],
)
def test_limits_must_be_positive(field: str) -> None:
    with pytest.raises(ValidationError, match="greater than 0"):
        Settings.model_validate({field: 0})


def test_budgets_can_be_switched_off() -> None:
    assert Settings(token_budget_per_day=None).token_budget_per_day is None


@pytest.mark.parametrize("field", ["anthropic_api_key", "upstream_token_private_key"])
def test_a_blank_key_means_the_feature_is_off(field: str) -> None:
    assert getattr(Settings.model_validate({field: ""}), field) is None


def test_the_signing_key_is_in_neither_the_repr_nor_the_error_about_another_setting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    values = {"upstream_token_private_key": "hunter2"}

    settings = Settings.model_validate(values)
    monkeypatch.setenv("GATEWAY_APPROVAL_POLL_S", "99")
    with pytest.raises(ValidationError) as raised:
        Settings.model_validate(values)

    assert not any("hunter2" in text for text in (repr(settings), str(settings), str(raised.value)))


def test_approvals_must_poll_more_often_than_they_time_out() -> None:
    with pytest.raises(ValueError, match="approval_poll_s"):
        Settings(approval_timeout_s=1, approval_poll_s=1)


def test_an_ordinary_result_at_the_limit_fits_in_the_default_answer_memory() -> None:
    assert 50 * 1024 * 1024 <= Settings().mcp_largest_answer < 54 * 1024 * 1024


@pytest.mark.parametrize(
    ("values", "at_least"),
    [
        ({"mcp_answer_memory_mib": 100}, 492),
        ({"mcp_max_result_bytes": 4 * 1024 * 1024}, 1392),
        ({"max_concurrent_tool_calls": 1024}, 1068),
    ],
)
def test_too_little_answer_memory_stops_startup_and_says_what_is_enough(
    values: dict[str, int], at_least: int
) -> None:
    with pytest.raises(ValidationError, match=f"set it to at least {at_least} and raise the cont"):
        Settings.model_validate(values)

    Settings.model_validate(values | {"mcp_answer_memory_mib": at_least})
    with pytest.raises(ValidationError):
        Settings.model_validate(values | {"mcp_answer_memory_mib": at_least - 1})


def test_held_calls_wait_less_than_mcp_clients_time_out_by_default() -> None:
    settings = Settings()

    assert settings.approval_timeout_s < 60  # the TypeScript MCP SDK's request timeout
    assert (settings.approval_poll_s, settings.approval_max_pending_per_tenant) == (0.5, 10)
    with pytest.raises(ValueError, match="3600"):
        Settings(approval_timeout_s=3601)


def test_a_hold_that_leaves_no_time_for_the_call_stops_startup_and_says_what_to_change() -> None:
    Settings(approval_timeout_s=50, mcp_client_timeout_s=60)
    Settings(approval_timeout_s=3600, mcp_client_timeout_s=3610)

    with pytest.raises(ValueError, match=r"GATEWAY_APPROVAL_TIMEOUT_S to 50 or less.*at least 61"):
        Settings(approval_timeout_s=51)


@pytest.mark.parametrize(
    "field", ["max_concurrent_chats", "max_concurrent_tool_calls", "max_loop_lag_s"]
)
def test_admission_limits_must_be_positive(field: str) -> None:
    with pytest.raises(ValueError, match=field):
        Settings.model_validate({field: 0})


def test_a_tool_nobody_has_seen_is_held_unless_the_setting_says_trust(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert Settings().tool_first_sight is FirstSight.HOLD
    monkeypatch.setenv("GATEWAY_TOOL_FIRST_SIGHT", "trust")
    assert Settings().tool_first_sight is FirstSight.TRUST
