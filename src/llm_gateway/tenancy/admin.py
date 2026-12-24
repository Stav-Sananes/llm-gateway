import uuid
from contextlib import suppress

from llm_gateway.tenancy.keys import IssuedKey, issue_key
from llm_gateway.tenancy.model import StoredKey, Tenant
from llm_gateway.tenancy.ports import (
    DuplicateTenantError,
    KeyCache,
    KeyCacheUnavailableError,
    KeyNotFoundError,
    TenantNotFoundError,
    TenantStore,
)


class KeyCacheNotClearedError(Exception):
    """The key was revoked, but its cache entry could not be removed."""


OPERATORS = "_operators"  # not a customer: owns the audit chain of gateway-wide decisions


async def operators_of(store: TenantStore) -> Tenant:
    """Created on first use. It has no API key, so nobody can call the gateway as it."""
    found = await store.tenant_named(OPERATORS)
    if found is None:
        with suppress(DuplicateTenantError):  # someone else has just created it
            await store.add_tenant(Tenant(id=uuid.uuid4(), name=OPERATORS))
        found = await store.tenant_named(OPERATORS)
    if found is None:
        raise TenantNotFoundError(f"no tenant named {OPERATORS!r}")
    return found


class TenantAdmin:
    def __init__(self, store: TenantStore, cache: KeyCache) -> None:
        self._store = store
        self._cache = cache

    async def create_tenant(self, name: str) -> Tenant:
        """
        Create a new tenant with the given name.
        """
        if name == OPERATORS:
            raise DuplicateTenantError(f"the name {name!r} is reserved")
        tenant_id = uuid.uuid4()
        tenant = Tenant(id=tenant_id, name=name)
        await self._store.add_tenant(tenant)
        return tenant

    async def create_key(self, tenant_name: str) -> IssuedKey:
        """
        Issue a key for the tenant. The plaintext is returned once; only its hash is stored.
        """
        tenant = await self._store.tenant_named(name=tenant_name)
        if tenant is None or tenant.name == OPERATORS:  # with a key, a caller would share its chain
            raise TenantNotFoundError(f"no tenant named {tenant_name!r}")
        issued_key = issue_key()
        await self._store.add_key(
            StoredKey(
                tenant_id=tenant.id,
                prefix=issued_key.prefix,
                key_hash=issued_key.key_hash,
            )
        )
        return issued_key

    async def revoke_key(self, prefix: str) -> None:
        """
        Revoke a key and mark it revoked in the cache. Raises KeyNotFoundError if no key has this
        prefix, and KeyCacheNotClearedError if the cache can't be reached.
        """
        key = await self._store.key_with_prefix(prefix)
        if key is None:
            raise KeyNotFoundError(f"no key with prefix {prefix!r}")
        await self._store.revoke_key(prefix=prefix)
        try:
            await self._cache.mark_revoked(key.key_hash)
        except KeyCacheUnavailableError as error:
            raise KeyCacheNotClearedError(
                f"key {prefix} is revoked, but the key cache could not be cleared; "
                "it keeps working until its cache entry expires"
            ) from error
