"""A limit on how much of an HTTP response is taken in, counted while it is being read.

Both sizes are counted: as sent, and after decompression. The first alone lets a few kilobytes
of gzip grow to gigabytes. The second alone misses bytes after the end of the gzip data, which
the decoder keeps in memory without giving anything out.
"""

from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable

import httpx2


class ResponseTooLargeError(httpx2.SSEError):
    """The body went over the limit, so the rest was not read.

    An SSEError because the MCP SDK gives up on a stream at once for that type. After any other
    error it may try to resume the stream, for as long as the server likes.
    """


class StackedEncodingsError(Exception):
    """The body is compressed more than once, which hides the sizes in between from the count."""


def limit_body(response: httpx2.Response, max_bytes: int, on_exceeded: Callable[[], None]) -> None:
    """Make `response`, not read yet, give at most `max_bytes`, already decompressed.

    `on_exceeded` is called when it is cut off, because the reader may hide the error.
    """
    if len(response.headers.get_list("content-encoding", split_commas=True)) > 1:
        raise StackedEncodingsError
    if not isinstance(response.stream, httpx2.AsyncByteStream):
        raise TypeError("only responses of an async client can be limited")

    async def limited(chunks: AsyncIterable[bytes]) -> AsyncIterator[bytes]:
        size = 0
        async for chunk in chunks:
            size += len(chunk)
            if size > max_bytes:
                on_exceeded()
                raise ResponseTooLargeError(f"response over {max_bytes} bytes")
            yield chunk

    as_sent = response.stream
    decoding = httpx2.Response(
        response.status_code,
        headers=response.headers,
        stream=_Body(limited(as_sent), as_sent.aclose),
        request=response.request,
    )
    response.stream = _Body(limited(decoding.aiter_bytes()), as_sent.aclose)
    response.headers.pop("content-encoding", None)


class _Body(httpx2.AsyncByteStream):
    def __init__(self, chunks: AsyncIterator[bytes], close: Callable[[], Awaitable[None]]) -> None:
        self._chunks = chunks
        self._close = close

    def __aiter__(self) -> AsyncIterator[bytes]:
        return self._chunks

    async def aclose(self) -> None:
        await self._close()
