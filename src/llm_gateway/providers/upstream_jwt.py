"""Upstream tokens as JWTs signed with ES256 (ECDSA on the P-256 curve).

The gateway holds the private key and upstreams hold only public keys, so an upstream can
check a token but can't make one. A key's id is the thumbprint of the key itself, so the
two can't be mismatched. To rotate: give the upstreams the new public key next to the old
one, switch the gateway to the new private key, then drop the old public key.
"""

import base64
import hashlib
import json
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from typing import Any

import jwt
from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.serialization import (
    load_pem_private_key,
    load_pem_public_key,
)
from jwt.algorithms import ECAlgorithm

from llm_gateway.tenancy.model import Tenant
from llm_gateway.tenancy.upstream_token import (
    CLOCK_SKEW_S,
    TOKEN_LIFETIME_S,
    InvalidUpstreamTokenError,
    VerifiedCaller,
)

# Unix seconds. Wall-clock time, because another machine reads it.
Clock = Callable[[], float]

_ALGORITHM = "ES256"
_CLAIMS = ("iss", "aud", "sub", "tenant_name", "iat", "nbf", "exp", "jti")
_BAD_PEM = (ValueError, TypeError, UnsupportedAlgorithm)


class JwtUpstreamTokenIssuer:
    def __init__(self, issuer: str, private_key_pem: str, clock: Clock = time.time) -> None:
        self._issuer = issuer
        self._key = _private_key(private_key_pem)
        self._key_id = _thumbprint(self._key.public_key())
        self._clock = clock

    def issue(self, tenant: Tenant, upstream: str) -> str:
        now = int(self._clock())
        claims = {
            "iss": self._issuer,
            "aud": upstream,
            "sub": str(tenant.id),
            "tenant_name": tenant.name,
            "iat": now,
            "nbf": now,
            "exp": now + TOKEN_LIFETIME_S,
            "jti": str(uuid.uuid4()),
        }
        return jwt.encode(claims, self._key, _ALGORITHM, headers={"kid": self._key_id})


class JwtUpstreamTokenVerifier:
    """What one upstream runs. `audience` is that upstream's own identifier."""

    def __init__(
        self,
        issuer: str,
        audience: str,
        public_key_pems: Sequence[str],
        clock: Clock = time.time,
    ) -> None:
        self._issuer = issuer
        self._audience = audience
        self._keys = {_thumbprint(key): key for key in map(_public_key, public_key_pems)}
        self._clock = clock

    def verify(self, token: str) -> VerifiedCaller:
        """Raises InvalidUpstreamTokenError unless every check passes."""
        try:
            claims = self._signed_claims(token)
            self._check_times(claims)
            return _caller(claims)
        except (jwt.PyJWTError, ValueError) as error:
            # Only the kind of error: its message can quote text the sender put in the token.
            raise InvalidUpstreamTokenError(type(error).__name__) from None

    def _signed_claims(self, token: str) -> dict[str, Any]:
        key = self._keys.get(jwt.get_unverified_header(token).get("kid", ""))
        if key is None:
            raise InvalidUpstreamTokenError("unknown key id")
        return jwt.decode(
            token,
            key,
            algorithms=[_ALGORITHM],  # never the token's own "alg": that is the attacker's
            issuer=self._issuer,
            audience=self._audience,
            options={
                "require": list(_CLAIMS),
                "strict_aud": True,  # one audience, not a list that happens to include ours
                # PyJWT reads the system clock; _check_times uses the one we were given.
                "verify_exp": False,
                "verify_nbf": False,
                "verify_iat": False,
            },
        )

    def _check_times(self, claims: Mapping[str, Any]) -> None:
        # Exactly int: JSON also allows Infinity and true, and an endless token is no token.
        if any(type(claims[name]) is not int for name in ("iat", "nbf", "exp")):
            raise InvalidUpstreamTokenError("iat, nbf and exp must be whole seconds")
        now = self._clock()
        if now >= claims["exp"] + CLOCK_SKEW_S:
            raise InvalidUpstreamTokenError("expired")
        if now < max(claims["iat"], claims["nbf"]) - CLOCK_SKEW_S:
            raise InvalidUpstreamTokenError("not valid yet")


def _caller(claims: Mapping[str, Any]) -> VerifiedCaller:
    name, token_id = claims["tenant_name"], claims["jti"]
    if not (isinstance(name, str) and name and token_id):
        raise InvalidUpstreamTokenError("tenant_name and jti must be non-empty text")
    return VerifiedCaller(Tenant(uuid.UUID(claims["sub"]), name), token_id, claims["exp"])


def _private_key(pem: str) -> ec.EllipticCurvePrivateKey:
    try:
        key = load_pem_private_key(pem.encode(), password=None)
    except _BAD_PEM:
        key = None
    if isinstance(key, ec.EllipticCurvePrivateKey) and isinstance(key.curve, ec.SECP256R1):
        return key
    # Says nothing about the value: it may be a real key with a typo in it.
    raise ValueError("the signing key must be an unencrypted P-256 private key in PEM form")


def _public_key(pem: str) -> ec.EllipticCurvePublicKey:
    try:
        key = load_pem_public_key(pem.encode())
    except _BAD_PEM:
        key = None
    if isinstance(key, ec.EllipticCurvePublicKey) and isinstance(key.curve, ec.SECP256R1):
        return key
    raise ValueError("each verification key must be a P-256 public key in PEM form")


def _thumbprint(key: ec.EllipticCurvePublicKey) -> str:
    """RFC 7638: the standard way to name a key by its own contents."""
    jwk = json.dumps(ECAlgorithm.to_jwk(key, as_dict=True), sort_keys=True, separators=(",", ":"))
    return base64.urlsafe_b64encode(hashlib.sha256(jwk.encode()).digest()).rstrip(b"=").decode()
