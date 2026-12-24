import base64
import hashlib
import hmac
import json
import logging
import traceback
from typing import Any
from uuid import UUID

import jwt
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec

from llm_gateway.providers.upstream_jwt import JwtUpstreamTokenIssuer, JwtUpstreamTokenVerifier
from llm_gateway.tenancy.model import Tenant
from llm_gateway.tenancy.upstream_token import InvalidUpstreamTokenError

ACME = Tenant(UUID(int=1), "acme")
GLOBEX = Tenant(UUID(int=2), "globex")
GATEWAY = "https://gateway.test"
SQL, FILES = "https://sql.test/mcp", "https://files.test/mcp"
NOW = 1_800_000_000


class FakeClock:
    def __init__(self) -> None:
        self.now = float(NOW)

    def __call__(self) -> float:
        return self.now


def new_private_pem(curve: ec.EllipticCurve | None = None) -> str:
    key = ec.generate_private_key(curve or ec.SECP256R1())
    return key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode()


def public_pem(private_pem: str) -> str:
    key = serialization.load_pem_private_key(private_pem.encode(), password=None)
    return (
        key.public_key()
        .public_bytes(serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo)
        .decode()
    )


GATEWAY_KEY, OTHER_KEY = new_private_pem(), new_private_pem()


def token_for(
    tenant: Tenant = ACME,
    upstream: str = SQL,
    issuer: str = GATEWAY,
    key: str = GATEWAY_KEY,
    clock: FakeClock | None = None,
) -> str:
    return JwtUpstreamTokenIssuer(issuer, key, clock or FakeClock()).issue(tenant, upstream)


def verifier(
    audience: str = SQL, keys: tuple[str, ...] = (GATEWAY_KEY,), clock: FakeClock | None = None
) -> JwtUpstreamTokenVerifier:
    return JwtUpstreamTokenVerifier(
        GATEWAY, audience, [public_pem(key) for key in keys], clock or FakeClock()
    )


def contents(token: str) -> tuple[dict[str, Any], dict[str, Any]]:
    claims = jwt.decode(token, options={"verify_signature": False})
    return jwt.get_unverified_header(token), claims


def signed_by_the_gateway(claims: dict[str, Any]) -> str:
    """Any claims at all, with a genuine signature: only the claim checks can refuse them."""
    header, _ = contents(token_for())
    return jwt.encode(claims, GATEWAY_KEY, "ES256", headers={"kid": header["kid"]})


def segment(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def assert_refused(token: str, why: str, by: JwtUpstreamTokenVerifier | None = None) -> None:
    with pytest.raises(InvalidUpstreamTokenError, match=why):
        (by or verifier()).verify(token)


# What a genuine token says


def test_the_upstream_learns_which_tenant_is_calling() -> None:
    caller = verifier().verify(token_for(ACME))

    assert caller.tenant == ACME
    assert caller.expires_at == NOW + 60


def test_a_token_carries_exactly_the_agreed_claims() -> None:
    header, claims = contents(token_for(ACME, SQL))

    assert header["alg"] == "ES256"
    assert claims.pop("jti")
    assert claims == {
        "iss": GATEWAY,
        "aud": SQL,
        "sub": str(ACME.id),
        "tenant_name": "acme",
        "iat": NOW,
        "nbf": NOW,
        "exp": NOW + 60,
    }


def test_every_token_has_its_own_id() -> None:
    issuer = JwtUpstreamTokenIssuer(GATEWAY, GATEWAY_KEY, FakeClock())

    ids = {verifier().verify(issuer.issue(ACME, SQL)).token_id for _ in range(100)}

    assert len(ids) == 100


def test_a_tenant_name_in_any_script_survives_the_trip() -> None:
    tenant = Tenant(UUID(int=3), 'חברה "א" 🏢')

    assert verifier().verify(token_for(tenant)).tenant == tenant


# Key rotation


def test_a_key_is_named_by_its_standard_thumbprint() -> None:
    """RFC 7638, so any JWT library that reads our public key works out the same id."""
    key = serialization.load_pem_public_key(public_pem(GATEWAY_KEY).encode())
    assert isinstance(key, ec.EllipticCurvePublicKey)
    x, y = (segment(n.to_bytes(32)) for n in (key.public_numbers().x, key.public_numbers().y))
    canonical = f'{{"crv":"P-256","kty":"EC","x":"{x}","y":"{y}"}}'

    header, _ = contents(token_for())

    assert header["kid"] == segment(hashlib.sha256(canonical.encode()).digest())


def test_during_a_rotation_tokens_from_the_old_and_the_new_key_both_work() -> None:
    rotating = verifier(keys=(GATEWAY_KEY, OTHER_KEY))

    assert rotating.verify(token_for(key=GATEWAY_KEY)).tenant == ACME
    assert rotating.verify(token_for(key=OTHER_KEY)).tenant == ACME


def test_after_a_rotation_the_retired_key_is_refused() -> None:
    assert_refused(token_for(key=GATEWAY_KEY), "unknown key id", by=verifier(keys=(OTHER_KEY,)))


# Attacks


def test_a_token_for_one_upstream_is_refused_by_another() -> None:
    assert_refused(token_for(upstream=SQL), "InvalidAudienceError", by=verifier(audience=FILES))


def test_a_token_naming_several_audiences_is_refused() -> None:
    _, claims = contents(token_for())

    assert_refused(signed_by_the_gateway(claims | {"aud": [SQL, FILES]}), "InvalidAudienceError")


def test_a_token_from_another_issuer_is_refused() -> None:
    assert_refused(token_for(issuer="https://evil.test"), "InvalidIssuerError")


def test_a_token_works_until_its_expiry_plus_the_clock_skew() -> None:
    clock = FakeClock()
    token, upstream = token_for(), verifier(clock=clock)

    clock.now = NOW + 60 + 4.9
    assert upstream.verify(token).tenant == ACME

    clock.now = NOW + 60 + 5
    assert_refused(token, "expired", by=upstream)


def test_a_token_from_the_future_is_refused_beyond_the_clock_skew() -> None:
    clock = FakeClock()
    token, upstream = token_for(), verifier(clock=clock)

    clock.now = NOW - 5
    assert upstream.verify(token).tenant == ACME

    clock.now = NOW - 5.1
    assert_refused(token, "not valid yet", by=upstream)


@pytest.mark.parametrize("claim", ["nbf", "iat"])
def test_either_start_time_in_the_future_is_enough_to_refuse(claim: str) -> None:
    _, claims = contents(token_for())

    assert_refused(signed_by_the_gateway(claims | {claim: NOW + 30}), "not valid yet")


@pytest.mark.parametrize("claim", ["iss", "aud", "sub", "tenant_name", "iat", "nbf", "exp", "jti"])
def test_a_token_missing_any_claim_is_refused(claim: str) -> None:
    _, claims = contents(token_for())
    del claims[claim]

    assert_refused(signed_by_the_gateway(claims), "MissingRequiredClaimError")


@pytest.mark.parametrize(
    ("claim", "value", "why"),
    [
        ("exp", float("inf"), "whole seconds"),
        ("exp", float("nan"), "whole seconds"),
        ("exp", str(NOW + 60), "whole seconds"),
        ("nbf", True, "whole seconds"),
        ("iat", [NOW], "whole seconds"),
        ("sub", "not-a-uuid", "ValueError"),
        ("sub", 1, "InvalidSubjectError"),
        ("tenant_name", "", "non-empty text"),
        ("tenant_name", ["acme"], "non-empty text"),
        ("jti", "", "non-empty text"),
        ("jti", 7, "InvalidJTIError"),
    ],
)
def test_a_claim_of_the_wrong_kind_is_refused(claim: str, value: object, why: str) -> None:
    _, claims = contents(token_for())

    assert_refused(signed_by_the_gateway(claims | {claim: value}), why)


def test_a_token_signed_with_another_key_under_the_gateways_key_id_is_refused() -> None:
    header, claims = contents(token_for())
    forged = jwt.encode(claims, OTHER_KEY, "ES256", headers={"kid": header["kid"]})

    assert_refused(forged, "InvalidSignatureError")


def test_a_token_with_an_unknown_key_id_is_refused() -> None:
    _, claims = contents(token_for())
    forged = jwt.encode(claims, GATEWAY_KEY, "ES256", headers={"kid": "no-such-key"})

    assert_refused(forged, "unknown key id")


def test_a_token_without_a_key_id_is_refused() -> None:
    _, claims = contents(token_for())

    assert_refused(jwt.encode(claims, GATEWAY_KEY, "ES256"), "unknown key id")


def test_an_unsigned_token_is_refused() -> None:
    header, claims = contents(token_for())
    unsigned = jwt.encode(claims, "", "none", headers={"kid": header["kid"]})

    assert_refused(unsigned, "InvalidAlgorithmError")


def test_an_hs256_token_keyed_with_the_public_key_is_refused() -> None:
    """The classic confusion attack: the public key is no secret, so anyone could do this.

    Signed by hand, because PyJWT refuses to use a PEM key as an HMAC secret.
    """
    header, claims = contents(token_for())
    signing_input = ".".join(
        segment(json.dumps(part).encode()) for part in (header | {"alg": "HS256"}, claims)
    )
    secret = public_pem(GATEWAY_KEY).encode()
    mac = hmac.new(secret, signing_input.encode(), hashlib.sha256).digest()

    assert_refused(f"{signing_input}.{segment(mac)}", "InvalidAlgorithmError")


def test_changing_the_tenant_breaks_the_signature() -> None:
    header, claims, signature = token_for(ACME).split(".")
    payload = json.loads(base64.urlsafe_b64decode(claims + "=="))
    tampered = segment(json.dumps(payload | {"sub": str(GLOBEX.id)}).encode())

    assert_refused(f"{header}.{tampered}.{signature}", "InvalidSignatureError")


def test_one_tenants_token_never_speaks_for_another() -> None:
    acme, globex = token_for(ACME), token_for(GLOBEX)
    header, _, acme_signature = acme.split(".")
    globex_claims = globex.split(".")[1]

    # Whoever presents it, Acme's token opens Acme's data only...
    assert verifier().verify(acme).tenant == ACME
    # ...and its signature can't be moved onto Globex's claims.
    assert_refused(f"{header}.{globex_claims}.{acme_signature}", "InvalidSignatureError")


@pytest.mark.parametrize("garbage", ["", "a.b.c", "....", "\ud800", "é.é.é", "x" * 100_000])
def test_garbage_is_refused_like_any_bad_token(garbage: str) -> None:
    assert_refused(garbage, "DecodeError|UnicodeEncodeError")


# Secrets


def secret_lines(pem: str) -> list[str]:
    return pem.splitlines()[1:-1]


def test_the_private_key_is_not_in_the_issuers_repr() -> None:
    shown = repr(JwtUpstreamTokenIssuer(GATEWAY, GATEWAY_KEY))

    assert not any(line in shown for line in secret_lines(GATEWAY_KEY))


def test_issuing_and_refusing_log_no_key_and_no_token(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)

    token = token_for()
    assert_refused(token, "InvalidAudienceError", by=verifier(audience=FILES))

    assert not any(line in caplog.text for line in [token, *secret_lines(GATEWAY_KEY)])


def test_a_refusal_does_not_quote_the_token() -> None:
    token = token_for()

    with pytest.raises(InvalidUpstreamTokenError) as refused:
        verifier(audience=FILES).verify(token)

    shown = "".join(traceback.format_exception(refused.value))
    assert not any(part in shown for part in token.split("."))


def test_a_refusal_does_not_repeat_text_the_sender_chose() -> None:
    header = {"alg": "ES256", "crit": ["\nINFO forged log line"]}
    token = ".".join([segment(json.dumps(header).encode()), segment(b"{}"), segment(b"x")])

    with pytest.raises(InvalidUpstreamTokenError) as refused:
        verifier().verify(token)

    assert "forged" not in str(refused.value)


@pytest.mark.parametrize(
    "bad_key",
    [
        GATEWAY_KEY.replace("-----END", "=broken=-----END"),
        "\n".join(secret_lines(GATEWAY_KEY)),
        new_private_pem(ec.SECP384R1()),
        public_pem(GATEWAY_KEY),
        "",
    ],
    ids=["corrupt", "no PEM armour", "wrong curve", "public key", "empty"],
)
def test_an_unusable_private_key_is_refused_at_startup_without_being_shown(bad_key: str) -> None:
    with pytest.raises(ValueError, match="P-256 private key") as refused:
        JwtUpstreamTokenIssuer(GATEWAY, bad_key)

    shown = "".join(traceback.format_exception(refused.value))
    assert not any(line in shown for line in secret_lines(bad_key))


def test_a_private_key_given_to_the_verifier_by_mistake_is_refused_without_being_shown() -> None:
    with pytest.raises(ValueError, match="P-256 public key") as refused:
        JwtUpstreamTokenVerifier(GATEWAY, SQL, [GATEWAY_KEY])

    shown = "".join(traceback.format_exception(refused.value))
    assert not any(line in shown for line in secret_lines(GATEWAY_KEY))


def test_a_public_key_on_another_curve_is_refused_at_startup() -> None:
    with pytest.raises(ValueError, match="P-256 public key"):
        JwtUpstreamTokenVerifier(GATEWAY, SQL, [public_pem(new_private_pem(ec.SECP384R1()))])
