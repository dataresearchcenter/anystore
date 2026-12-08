from __future__ import annotations

from itertools import chain
from typing import (
    IO,
    TYPE_CHECKING,
    Any,
    AnyStr,
    BinaryIO,
    Generator,
    TextIO,
    TypeAlias,
)

from anystore.logic.constants import CHUNK_SIZE
from anystore.types import Uri as _Uri

if TYPE_CHECKING:
    from anystore.store import Store

Uri: TypeAlias = _Uri | BinaryIO | TextIO


def stream(reader: IO, writer: IO, chunk_size: int = CHUNK_SIZE) -> int:
    """Copy data from *reader* to *writer* in chunks. Returns streamed bytes
    count."""
    size = 0
    while chunk := reader.read(chunk_size):
        writer.write(chunk)
        size += len(chunk)
    return size


def stream_iter(
    reader: IO, writer: IO, chunk_size: int = CHUNK_SIZE
) -> Generator[int, None, None]:
    """Copy data from *reader* to *writer* in chunks. Iter byte size after each
    completed chunk."""
    while chunk := reader.read(chunk_size):
        writer.write(chunk)
        yield len(chunk)


def stream_bytes(key: str, source: "Store", target: "Store", **kwargs: Any) -> int:
    """Stream binary content for *key* from *source* to *target* store. Returns
    streamed bytes count"""
    with source.open(key, "rb", **kwargs) as i:
        with target.open(key, "wb") as o:
            return stream(i, o)


def _is_seekable(fh: IO) -> bool:
    """Test whether a file handle actually supports seeking.

    ``fsspec``'s ``HTTPStreamFile.seekable()`` returns ``True`` but
    ``seek`` raises ``ValueError``, so we perform a real no-op seek
    instead of trusting the method.
    """
    try:
        fh.seek(1, 0)
        fh.seek(0, 0)
        return True
    except (ValueError, OSError):
        return False


def _iter_lines_chunked(
    fh: IO, chunk_size: int = CHUNK_SIZE, head: Any = None
) -> Generator[AnyStr, None, None]:
    """Line iterator using chunk-based reading for non-seekable streams. `head`
    is content already read from `fh`."""
    empty = fh.read(0)
    sep = b"\n" if isinstance(empty, bytes) else "\n"
    # pieces of a line spanning chunks, joined once it is complete: re-slicing a
    # growing buffer per line or per chunk is quadratic
    pending: list[Any] = []
    chunks = iter(lambda: fh.read(chunk_size), empty)
    for chunk in chain([head], chunks) if head else chunks:
        first, *lines = chunk.split(sep)
        pending.append(first)
        if lines:
            yield empty.join(pending)
            pending = [lines.pop()]
            yield from lines
    if tail := empty.join(pending):
        yield tail


def iter_lines(fh: IO, chunk_size: int = CHUNK_SIZE) -> Generator[AnyStr, None, None]:
    """Lazily iterate lines from a file handle, falling back to chunk-based
    reading for non-seekable streams (e.g. HTTP streaming files in fsspec)."""
    # probe by reading instead of `_is_seekable`: a codec over a stream (zstd
    # over http) seeks forward but can't rewind, which would lose the first byte
    head = fh.read(1)
    try:
        fh.seek(0, 0)
    except (ValueError, OSError):
        yield from _iter_lines_chunked(fh, chunk_size, head)
        return
    # not `readlines()`, which reads the whole file before the first line
    yield from iter(fh.readline, fh.read(0))
