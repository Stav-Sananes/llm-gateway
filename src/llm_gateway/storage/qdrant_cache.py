"""AnswerStore on Qdrant: one collection, every query filtered to one tenant and context.

Tenants share the collection but never each other's answers: every search filters on
tenant_id and context_hash (both indexed) before similarity is considered. Qdrant has no
TTL, so points carry expires_at: searches skip expired points, and every `sweep_every`
writes delete them.
"""

import time
from collections.abc import Callable, Mapping, Sequence
from uuid import NAMESPACE_URL, uuid5

import anyio
import httpx
from qdrant_client import AsyncQdrantClient, models
from qdrant_client.http.exceptions import ResponseHandlingException, UnexpectedResponse

from llm_gateway.cache.model import CachedAnswer, CacheKey
from llm_gateway.cache.ports import AnswerStoreUnavailableError, Neighbour

COLLECTION = "gw_semantic_cache"
_INDEXES = {
    "tenant_id": models.PayloadSchemaType.KEYWORD,
    "context_hash": models.PayloadSchemaType.KEYWORD,
    "expires_at": models.PayloadSchemaType.FLOAT,
}
# Activation takes milliseconds (40 at most when measured). The bound leaves a lookup, which
# may take 1 s in all, time to go on, and keeps a Qdrant that is broken for good cheap.
_ACTIVATION_TIMEOUT_S = 0.3
_ACTIVATION_POLL_S = 0.01
_UNAVAILABLE = (UnexpectedResponse, ResponseHandlingException, httpx.HTTPError, OSError, ValueError)


class QdrantAnswerStore:
    def __init__(
        self,
        client: AsyncQdrantClient,
        dimensions: int,
        sweep_every: int = 100,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._client = client
        self._dimensions = dimensions
        self._sweep_every = sweep_every
        self._clock = clock
        self._writes = 0
        self._ready = False
        self._ensuring = anyio.Lock()  # concurrent first lookups would race to create it

    async def nearest(
        self, key: CacheKey, vector: Sequence[float], min_score: float, now: float, limit: int
    ) -> Sequence[Neighbour]:
        try:
            await self._ensure_collection()
            found = await self._client.query_points(
                COLLECTION,
                query=list(vector),
                query_filter=_same_question_space(key, now),
                score_threshold=min_score,
                limit=limit,
                with_payload=True,
            )
        except _UNAVAILABLE as error:
            raise self._unavailable(error) from error
        return [_neighbour(point) for point in found.points]

    async def put(
        self, key: CacheKey, vector: Sequence[float], answer: CachedAnswer, expires_at: float
    ) -> None:
        point = models.PointStruct(
            # The same question in the same context overwrites, so repeats don't pile up.
            id=str(uuid5(NAMESPACE_URL, f"{key.tenant_id}|{key.context_hash}|{key.question}")),
            vector=list(vector),
            payload={
                "tenant_id": str(key.tenant_id),
                "context_hash": key.context_hash,
                "question": key.question,
                "content": answer.content,
                "finish_reason": answer.finish_reason,
                "model": answer.model,
                "expires_at": expires_at,
            },
        )
        try:
            await self._ensure_collection()
            await self._client.upsert(COLLECTION, points=[point], wait=False)
            self._writes += 1
            if self._writes % self._sweep_every == 0:
                await self._delete_expired()
        except _UNAVAILABLE as error:
            raise self._unavailable(error) from error

    def _unavailable(self, error: Exception) -> AnswerStoreUnavailableError:
        if isinstance(error, UnexpectedResponse) and error.status_code == 404:
            # The collection is gone: Qdrant has no volume, so a restart comes back empty.
            # Create it again on the next call, instead of failing every call until the
            # gateway restarts.
            self._ready = False
        return AnswerStoreUnavailableError(type(error).__name__)

    async def _delete_expired(self) -> None:
        expired = models.FieldCondition(key="expires_at", range=models.Range(lt=self._clock()))
        await self._client.delete(
            COLLECTION,
            points_selector=models.FilterSelector(filter=models.Filter(must=[expired])),
            wait=False,
        )

    async def _ensure_collection(self) -> None:
        """Created on first use, not at startup: the gateway must start without Qdrant.

        Only what is missing is created. A slow Qdrant can take longer than one lookup may
        wait, but it finishes a request whose caller gave up, so the next lookup carries on
        from there instead of starting over and running out of time again.
        """
        if self._ready:
            return
        async with self._ensuring:
            if self._ready:
                return
            existing = await self._existing_collection()
            if existing is None and not await self._create_collection():
                existing = await self._existing_collection()
            if existing is not None:
                self._check_dimensions(existing)
            await self._create_missing_indexes(existing.payload_schema if existing else {})
            self._ready = True

    async def _existing_collection(self) -> models.CollectionInfo | None:
        """The collection once it can be read, or None if there is none.

        Qdrant lists a new collection just before it activates its shard, and answers 500
        to a read in between: a replica that lost the race to create it can land there.
        """
        give_up_at = anyio.current_time() + _ACTIVATION_TIMEOUT_S
        while True:
            try:
                return await self._client.get_collection(COLLECTION)
            except UnexpectedResponse as error:
                if error.status_code == 404:
                    return None
                if error.status_code != 500 or anyio.current_time() >= give_up_at:
                    raise
            await anyio.sleep(_ACTIVATION_POLL_S)

    async def _create_collection(self) -> bool:
        """False if another replica created it first."""
        try:
            await self._client.create_collection(
                COLLECTION,
                vectors_config=models.VectorParams(
                    size=self._dimensions, distance=models.Distance.COSINE
                ),
            )
        except UnexpectedResponse as error:
            if error.status_code != 409:
                raise
            return False
        return True

    async def _create_missing_indexes(
        self, existing: Mapping[str, models.PayloadIndexInfo]
    ) -> None:
        for field, schema in _INDEXES.items():
            if field not in existing or existing[field].data_type != schema:
                await self._client.create_payload_index(COLLECTION, field, field_schema=schema)

    def _check_dimensions(self, collection: models.CollectionInfo) -> None:
        # A collection left by another embedding model would fail every search.
        size = _vector_size(collection)
        if size != self._dimensions:
            raise AnswerStoreUnavailableError(
                f"{COLLECTION} holds {size}-dimension vectors; the embedder makes "
                f"{self._dimensions}. Drop the collection or fix GATEWAY_CACHE_EMBEDDING_DIMS."
            )


def _neighbour(point: models.ScoredPoint) -> Neighbour:
    payload = point.payload or {}
    try:
        answer = CachedAnswer(
            str(payload["content"]), str(payload["finish_reason"]), str(payload["model"])
        )
        return Neighbour(answer, float(point.score), str(payload["question"]))
    except KeyError as error:
        raise AnswerStoreUnavailableError(f"malformed point {point.id}") from error


def _vector_size(info: models.CollectionInfo) -> int | None:
    vectors = info.config.params.vectors
    return vectors.size if isinstance(vectors, models.VectorParams) else None


def _same_question_space(key: CacheKey, now: float) -> models.Filter:
    return models.Filter(
        must=[
            models.FieldCondition(
                key="tenant_id", match=models.MatchValue(value=str(key.tenant_id))
            ),
            models.FieldCondition(
                key="context_hash", match=models.MatchValue(value=key.context_hash)
            ),
            models.FieldCondition(key="expires_at", range=models.Range(gt=now)),
        ]
    )
