"""Runtime settings, read from GATEWAY_* environment variables."""

import math

from pydantic import BaseModel, Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from llm_gateway.limits.answer_room import MIB, largest_answer, memory_needed
from llm_gateway.tools.pinning import FirstSight

# Kept back from the MCP client's own timeout: auth, the audit writes and the network.
ANSWER_MARGIN_S = 5.0
# What a call approved at the very last moment still gets to reach its server and answer.
MIN_HELD_CALL_S = 5.0
# Rows with a few short values take about this many times their size once unpacked.
_UNPACKED_PER_BYTE = 25


class RouteTarget(BaseModel):
    provider: str
    model: str


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="GATEWAY_",
        hide_input_in_errors=True,  # an error about one setting would quote others, keys too
    )

    host: str = "0.0.0.0"  # noqa: S104 - container listens on all interfaces
    port: int = 8080
    # On SIGTERM, requests still running after this are cancelled (held approvals are then
    # abandoned, cleanly). Keep it below the orchestrator's grace period (Kubernetes: 30 s).
    shutdown_timeout_s: int = Field(default=20, gt=0)
    # How long an idle client connection stays open. Above the idle timeout of the proxy in
    # front (ingress-nginx and most load balancers: 60 s): otherwise the proxy reuses a
    # connection the gateway has just closed, and the request fails with a 502.
    keep_alive_timeout_s: int = Field(default=75, gt=0)

    upstream_name: str = "ollama"
    upstream_base_url: str = "http://localhost:11434/v1"
    # Read timeout applies per chunk read: it bounds the gap between tokens,
    # not the total generation time.
    upstream_connect_timeout_s: float = 2.0
    upstream_read_timeout_s: float = 60.0
    # How long a provider may take to start answering (its first chunk), whatever it sends
    # meanwhile. Counts as the provider failing: the router moves on and the breaker counts it.
    upstream_first_chunk_timeout_s: float = Field(default=20.0, gt=0)
    # Per provider: the connection pool's size, and the bulkhead's (calls in flight at
    # once). Real answers take seconds: in flight = requests/s * seconds per answer. Half
    # of max_concurrent_chats, so a provider that freezes holds at most half the chat
    # places until its calls time out, and the rest still reach the fallback.
    upstream_max_connections: int = Field(default=512, gt=0)
    # Admission (see http/admission.py): new requests get a 503 while the event loop runs
    # later than this, or past these many in flight (chat and tool calls apart). One tenant gets
    # at most half of the tool-call places, less when others are busy (http/tenant_shares.py). Each
    # provider also takes at most upstream_max_connections calls at once.
    max_loop_lag_s: float = Field(default=0.05, gt=0)
    max_concurrent_chats: int = Field(default=1024, gt=0)
    max_concurrent_tool_calls: int = Field(default=256, gt=0)

    # Anthropic is enabled when a key is set. The base URL is only overridden in tests.
    anthropic_api_key: SecretStr | None = None
    anthropic_base_url: str | None = None
    # Let Anthropic re-run a refused request on a fallback model (supported models only).
    anthropic_refusal_fallbacks: bool = True

    # Model name → ordered provider targets, as JSON, e.g.
    # {"smart": [{"provider": "anthropic", "model": "claude-opus-5-5"},
    #            {"provider": "ollama", "model": "qwen2.5:0.5b"}]}
    # Any other model name goes to `upstream_name` unchanged.
    routes: dict[str, list[RouteTarget]] = Field(default_factory=dict)
    # A provider's circuit opens after this many failures in a row, and is retried after reset.
    breaker_failure_threshold: int = Field(default=5, gt=0)
    breaker_reset_s: float = Field(default=30.0, gt=0)

    # Cedar policies for MCP tool calls; unset uses the packaged demo policies.
    policy_file: str | None = None
    # Upstream MCP servers behind /mcp, as JSON: {"sql": "http://sql:8000/mcp", ...}.
    # Names become tool prefixes (`sql__query`), so they must not contain "__" or end in "_".
    mcp_servers: dict[str, str] = Field(default_factory=dict)
    # A tool never seen before: "hold" keeps it from clients until a person approves its
    # definition (`llm-gateway tools`), "trust" lets it through. A changed tool always waits.
    tool_first_sight: FirstSight = FirstSight.HOLD
    # One deadline for each upstream MCP operation (connect, initialize, call).
    # Keep it under 60, the lifetime of an upstream token: a server refuses requests that a slow
    # operation starts after that.
    mcp_timeout_s: float = Field(default=30.0, gt=0)
    # Signs a short-lived token on every request to an MCP server, which tells it the tenant (an
    # unencrypted P-256 private key, PEM text; see docs/design/08). Unset: no token is sent.
    # Whoever holds this key can speak for every tenant.
    upstream_token_private_key: SecretStr | None = None
    # The `iss` claim. Staging and production need different names, and different keys.
    upstream_token_issuer: str = Field(default="llm-gateway", min_length=1)
    # Tool-call arguments over this are refused before the policy runs (parsing them is slow);
    # results over the second limit are withheld from the client.
    mcp_max_argument_bytes: int = Field(default=64 * 1024, gt=0)
    mcp_max_result_bytes: int = Field(default=1024 * 1024, gt=0)
    # What all answers of MCP servers together may add to the process, about. Large ones wait for
    # room, and one that would take more than its part is cut off (see docs/design/13). Keep the
    # container's memory limit at least 512 MiB above it. Raise both to raise mcp_max_result_bytes
    # or max_concurrent_tool_calls.
    mcp_answer_memory_mib: int = Field(default=512, gt=0)
    # How long the tenants' MCP clients wait for an answer (60 s in the TypeScript SDK). Every
    # tool call is answered 5 s before that, so one approved late gets less than mcp_timeout_s.
    # Raise it only if every client is configured to wait longer.
    mcp_client_timeout_s: float = Field(default=60.0, gt=ANSWER_MARGIN_S)
    # A call a policy holds for approval waits this long for a human, at most 10 s less than
    # its client waits. Each tenant may have this many waiting at once.
    approval_timeout_s: float = Field(default=50.0, gt=0, le=3600)
    approval_poll_s: float = Field(default=0.5, gt=0)
    approval_max_pending_per_tenant: int = Field(default=10, ge=0)

    # Semantic cache (Qdrant + an embedding model). Off unless enabled; when Qdrant or the
    # embedder is down, requests go on uncached.
    cache_enabled: bool = False
    qdrant_url: str = "http://localhost:6333"
    qdrant_api_key: SecretStr | None = None
    # Embeddings come from an OpenAI-compatible /embeddings endpoint; unset uses upstream_base_url.
    cache_embedding_base_url: str | None = None
    cache_embedding_model: str = "nomic-embed-text"
    cache_embedding_dims: int = Field(default=768, gt=0)
    cache_similarity_threshold: float = Field(default=0.95, gt=0, le=1)
    cache_ttl_s: float = Field(default=3600.0, gt=0)
    # Embedding the question and searching Qdrant, together, before going uncached.
    cache_timeout_s: float = Field(default=1.0, gt=0)

    # Request bodies over this get a 413 before they're read (chat and /mcp alike).
    max_request_bytes: int = Field(default=4 * 1024 * 1024, gt=0)
    # Usage events wait in a Redis Stream for the usage worker; past this length the oldest
    # are trimmed (the worker has been down too long).
    usage_stream_max_len: int = Field(default=100_000, gt=0)
    usage_worker_metrics_port: int = 9101

    database_url: str = "postgresql+asyncpg://gateway:gateway@localhost:5433/gateway"
    database_connect_timeout_s: float = 2.0
    database_statement_timeout_s: float = 5.0
    database_pool_size: int = 10

    redis_url: str = "redis://localhost:6379/0"
    # Short: when Redis hangs, auth falls back to Postgres instead of waiting.
    redis_timeout_s: float = 0.25
    # A cached key is re-checked against Postgres after this long. Also the upper bound on
    # how long a revoked key keeps working if its cache entry wasn't cleared, while Postgres
    # is up.
    key_cache_ttl_s: int = 60
    # How long a cached key is still accepted while Postgres is unavailable. The cost: a key
    # revoked during that window, whose cache mark was also lost, works until Postgres is
    # back or this runs out.
    key_cache_stale_s: int = Field(default=3600, gt=0)

    # Per tenant. The bucket holds `rate_limit_burst` requests and refills at the given rate.
    rate_limit_burst: int = Field(default=20, gt=0)
    rate_limit_per_s: float = Field(default=5.0, gt=0)
    # The same for MCP: tools/list and tools/call requests, in a bucket of their own, so an
    # agent's tool calls never use up its tenant's chat requests.
    mcp_rate_limit_burst: int = Field(default=40, gt=0)
    mcp_rate_limit_per_s: float = Field(default=10.0, gt=0)
    # Tokens (prompt + completion) per tenant per UTC day; None turns budgets off.
    token_budget_per_day: int | None = Field(default=1_000_000, gt=0)
    # Sent upstream as max_tokens when a request sets none, and reserved for the completion.
    default_max_tokens: int = Field(default=4096, gt=0)

    tracing_enabled: bool = False

    @model_validator(mode="after")
    def _approvals_poll_within_their_timeout(self) -> "Settings":
        if self.approval_poll_s >= self.approval_timeout_s:
            raise ValueError("approval_poll_s must be shorter than approval_timeout_s")
        return self

    @model_validator(mode="after")
    def _approved_calls_fit_in_the_clients_timeout(self) -> "Settings":
        reserved = ANSWER_MARGIN_S + MIN_HELD_CALL_S
        if self.approval_timeout_s + reserved > self.mcp_client_timeout_s:
            raise ValueError(
                f"a call approved at the last moment ({self.approval_timeout_s:g} s) could not be "
                f"answered before its client gives up ({self.mcp_client_timeout_s:g} s): set "
                f"GATEWAY_APPROVAL_TIMEOUT_S to {self.mcp_client_timeout_s - reserved:g} or less, "
                "or, if every MCP client waits longer, GATEWAY_MCP_CLIENT_TIMEOUT_S to at least "
                f"{self.approval_timeout_s + reserved:g}"
            )
        return self

    @property
    def mcp_largest_answer(self) -> int:
        """In bytes, once unpacked."""
        return largest_answer(self.mcp_answer_memory_mib * MIB, self.max_concurrent_tool_calls)

    @model_validator(mode="after")
    def _an_ordinary_result_fits_in_the_answer_memory(self) -> "Settings":
        # Twice, because servers often send a result as content and as structured content.
        needed = _UNPACKED_PER_BYTE * 2 * self.mcp_max_result_bytes
        if self.mcp_largest_answer < needed:
            calls = self.max_concurrent_tool_calls
            enough = memory_needed(needed, calls)
            raise ValueError(
                f"GATEWAY_MCP_ANSWER_MEMORY_MIB={self.mcp_answer_memory_mib} is too little for "
                f"results of {self.mcp_max_result_bytes} bytes and {calls} tool calls at once: set "
                f"it to at least {math.ceil(enough / MIB)} and raise the container's memory limit "
                "by as much, or lower GATEWAY_MCP_MAX_RESULT_BYTES or "
                "GATEWAY_MAX_CONCURRENT_TOOL_CALLS"
            )
        return self

    @field_validator("anthropic_api_key", "upstream_token_private_key", mode="before")
    @classmethod
    def _blank_key_means_none(cls, value: object) -> object:
        # Compose passes `${ANTHROPIC_API_KEY:-}` as an empty string when it's unset.
        return None if value == "" else value
