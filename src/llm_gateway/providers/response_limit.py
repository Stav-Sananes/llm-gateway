"""A limit on how much of an HTTP response is taken in, counted while it is being read.

Both sizes are counted: as sent, and after decompression. The first alone lets a few kilobytes
of gzip grow to gigabytes. The second alone misses bytes after the end of the gzip data, which
the decoder keeps in memory without giving anything out.

Before the reader gets a part, there must be room for what it becomes in memory
(limits/answer_room.py). Until then the rest stays with the server.
"""

from collections.abc import AsyncIterator, Awaitable, Callable

import httpx2

from llm_gateway.limits.answer_room import NoRoomError, Reading, Response


class ResponseTooLargeError(httpx2.SSEError):
    """The body went over the limit, so the rest was not read.

    An SSEError because the MCP SDK gives up on a stream at once for that type. After any other
    error it may try to resume the stream, for as long as the server likes.
    """


class AnswerRefusedError(httpx2.SSEError):
    """There was no room in memory for the answer, so the rest was not read."""


class StackedEncodingsError(Exception):
    """The body is compressed more than once, which hides the sizes in between from the count."""


class Intake:
    """What one operation reads, over all its responses: a list can come in many pages."""

    def __init__(self, max_bytes: int, reading: Reading) -> None:
        self.cut_off: str | None = None  # why. The reader may hide the error.
        self._reading = reading
        self._max_bytes = max_bytes
        self._sent = self._unzipped = 0

    def count_as_sent(self, chunk: bytes) -> None:
        self._sent += len(chunk)
        self._check(self._sent)

    def response(self) -> Response:
        return self._reading.response()

    async def take_in(self, chunk: bytes, response: Response) -> None:
        self._unzipped += len(chunk)
        self._check(self._unzipped)
        try:
            await response.take_in(chunk)
        except NoRoomError as error:
            self.cut_off = str(error)
            raise AnswerRefusedError(self.cut_off) from error

    def _check(self, size: int) -> None:
        if size > self._max_bytes:
            self.cut_off = f"response over {self._max_bytes} bytes"
            raise ResponseTooLargeError(self.cut_off)


def limit_body(response: httpx2.Response, intake: Intake) -> None:
    """Make `response`, not read yet, give only what `intake` lets in, already decompressed."""
    if len(response.headers.get_list("content-encoding", split_commas=True)) > 1:
        raise StackedEncodingsError
    if not isinstance(response.stream, httpx2.AsyncByteStream):
        raise TypeError("only responses of an async client can be limited")

    as_sent = response.stream
    is_event_stream = response.headers.get("content-type", "").startswith("text/event-stream")

    async def counted() -> AsyncIterator[bytes]:
        async for chunk in as_sent:
            intake.count_as_sent(chunk)
            yield chunk

    async def let_in() -> AsyncIterator[bytes]:
        arriving = intake.response()
        async for chunk in decoding.aiter_bytes():
            await intake.take_in(chunk, arriving)
            yield chunk
            # Asked for more after a whole event: it was a message on the way to the answer,
            # and nobody keeps those.
            if is_event_stream and (end := _end_of_last_event(chunk)):
                await arriving.start_again(chunk[end:])

    decoding = httpx2.Response(
        response.status_code,
        headers=response.headers,
        stream=_Body(counted(), as_sent.aclose),
        request=response.request,
    )
    response.stream = _Body(let_in(), as_sent.aclose)
    response.headers.pop("content-encoding", None)


def _end_of_last_event(chunk: bytes) -> int:
    """0 if no event ends here. One that ends across two chunks is missed, and counts on."""
    ends = (chunk.rfind(blank) + len(blank) for blank in (b"\n\n", b"\r\n\r\n") if blank in chunk)
    return max(ends, default=0)


class _Body(httpx2.AsyncByteStream):
    def __init__(self, chunks: AsyncIterator[bytes], close: Callable[[], Awaitable[None]]) -> None:
        self._chunks = chunks
        self._close = close

    def __aiter__(self) -> AsyncIterator[bytes]:
        return self._chunks

    async def aclose(self) -> None:
        await self._close()
