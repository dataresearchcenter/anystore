"""
fsspec-compatible filesystem backed by Redis (or fakeredis / Kvrocks).
"""

from __future__ import annotations

import io
from functools import cache
from typing import TYPE_CHECKING, Any

from fsspec.spec import AbstractFileSystem

from anystore.logging import get_logger
from anystore.settings import Settings
from anystore.util.misc import mask_uri

if TYPE_CHECKING:
    import fakeredis
    import redis

log = get_logger(__name__)


@cache
def _get_redis(uri: str) -> fakeredis.FakeStrictRedis | redis.Redis:
    import redis

    settings = Settings()
    if settings.redis_debug:
        import fakeredis

        con = fakeredis.FakeStrictRedis()
        con.ping()
        log.info("Redis connected: `fakeredis`")
        return con
    pool = redis.ConnectionPool.from_url(uri)
    con = redis.Redis(connection_pool=pool)
    con.ping()
    log.info(f"Redis connected: `{mask_uri(uri)}`")
    return con


class RedisFileSystem(AbstractFileSystem):
    """A flat key-value filesystem stored in Redis.

    Directories are emulated: any key containing ``/`` implicitly creates
    parent "directories".

    Parameters
    ----------
    url : str
        Redis connection URL (e.g. ``redis://localhost:6379/0``).
    """

    protocol = "redis"
    root_marker = ""
    native_ttl = True  # `Store` skips its emulated ttl check
    mget_chunk_size = 1000

    @classmethod
    def _get_kwargs_from_urls(cls, path: str) -> dict:
        from urllib.parse import urlparse

        parsed = urlparse(path)
        if not parsed.netloc:
            return {}
        # Reconstruct connection URL (scheme + auth + host + port + optional db)
        base = f"{parsed.scheme}://{parsed.netloc}"
        parts = parsed.path.strip("/").split("/", 1)
        if parts[0].isdigit():
            base += f"/{parts[0]}"
        return {"url": base}

    def __init__(self, url: str = "redis://localhost:6379/0", **storage_options):
        super().__init__(url=url, **storage_options)
        self._con = _get_redis(url)

    # ------------------------------------------------------------------
    # ls
    # ------------------------------------------------------------------

    def ls(self, path: str, detail: bool = True, **kwargs) -> list:  # type: ignore[override]
        path = self._strip_protocol(path).strip("/")
        prefix = f"{path}/" if path else ""

        entries: dict[str, dict] = {}
        pattern = f"{prefix}*" if prefix else "*"
        for raw_key in self._con.scan_iter(pattern):
            key = raw_key.decode() if isinstance(raw_key, bytes) else raw_key
            key = key.strip("/")

            if prefix:
                relative = key[len(prefix) :]
            else:
                relative = key

            if "/" in relative:
                child = relative.split("/", 1)[0]
                child_path = f"{prefix}{child}" if prefix else child
                if child_path not in entries:
                    entries[child_path] = {
                        "name": child_path,
                        "size": 0,
                        "type": "directory",
                    }
            else:
                try:
                    size = self._con.strlen(raw_key)
                except Exception:
                    continue  # skip non-string keys
                entries[key] = {
                    "name": key,
                    "size": size,
                    "type": "file",
                }

        result = list(entries.values())
        if not detail:
            return [e["name"] for e in result]
        return result

    # ------------------------------------------------------------------
    # exists
    # ------------------------------------------------------------------

    def exists(self, path, **kwargs):
        """Use fast path instead of AbstractFileSystem checking via .info()"""
        return bool(self._con.exists(path))

    # ------------------------------------------------------------------
    # info
    # ------------------------------------------------------------------

    def info(self, path: str, **kwargs) -> dict:
        path = self._strip_protocol(path).strip("/")
        if not path:
            return {"name": "", "size": 0, "type": "directory"}

        if self._con.exists(path):
            try:
                size = self._con.strlen(path)
            except Exception:
                raise FileNotFoundError(path)
            return {
                "name": path,
                "size": size,
                "type": "file",
            }

        # We don't check for implicit directory as this is not usage pattern for
        # anystore
        # pattern = f"{path}/*"
        # for _ in self._con.scan_iter(pattern, count=1):
        #     return {"name": path, "size": 0, "type": "directory"}

        raise FileNotFoundError(path)

    # ------------------------------------------------------------------
    # _open
    # ------------------------------------------------------------------

    def _open(  # type: ignore[override]
        self,
        path: str,
        mode: str = "rb",
        **kwargs,
    ) -> io.BytesIO | RedisFileWriter:
        path = self._strip_protocol(path).strip("/")
        if "r" in mode:
            data: bytes | None = self._con.get(path)  # type: ignore[assignment]
            if data is None:
                raise FileNotFoundError(path)
            return io.BytesIO(data)
        else:
            return RedisFileWriter(self, path, ttl=kwargs.get("ttl"))

    # ------------------------------------------------------------------
    # cat_file / pipe_file
    # ------------------------------------------------------------------

    def cat_file(self, path: str, start=None, end=None, **kwargs) -> bytes:
        path = self._strip_protocol(path).strip("/")
        data: bytes | None = self._con.get(path)  # type: ignore[assignment]
        if data is None:
            raise FileNotFoundError(path)
        if start is not None or end is not None:
            data = data[start:end]
        return data

    def cat(
        self,
        path: str | list[str],
        recursive: bool = False,
        on_error: str = "raise",
        **kwargs: Any,
    ) -> Any:
        """Fetch a list of paths with `MGET` instead of one `GET` per path."""
        if not isinstance(path, list) or recursive or kwargs:
            return super().cat(path, recursive=recursive, on_error=on_error, **kwargs)
        paths = [self._strip_protocol(p).strip("/") for p in path]
        out: dict[str, Any] = {}
        for i in range(0, len(paths), self.mget_chunk_size):
            chunk = paths[i : i + self.mget_chunk_size]
            for p, data in zip(chunk, self._con.mget(chunk)):
                if data is not None:
                    out[p] = data
                elif on_error == "raise":
                    raise FileNotFoundError(p)
                elif on_error == "return":
                    out[p] = FileNotFoundError(p)
        return out

    def pipe_file(self, path: str, value: bytes, mode="overwrite", **kwargs) -> None:
        path = self._strip_protocol(path).strip("/")
        if mode == "create" and self._con.exists(path):
            raise FileExistsError(path)
        self._con.set(path, value)

    # ------------------------------------------------------------------
    # rm_file
    # ------------------------------------------------------------------

    def rm_file(self, path: str) -> None:
        path = self._strip_protocol(path).strip("/")
        self._con.delete(path)

    def _rm(self, path: str) -> None:
        self.rm_file(path)

    # ------------------------------------------------------------------
    # mkdir / makedirs – no-op for flat store
    # ------------------------------------------------------------------

    def mkdir(self, path: str, create_parents: bool = True, **kwargs) -> None:
        pass

    def makedirs(self, path: str, exist_ok: bool = False) -> None:
        pass

    # ------------------------------------------------------------------
    # Protocol helpers
    # ------------------------------------------------------------------

    @classmethod
    def _strip_protocol(cls, path: str) -> str:
        if path.startswith("redis://"):
            path = path[len("redis://") :]
        return path.strip("/")


class RedisFileWriter(io.BytesIO):
    """Write buffer that flushes to Redis on close."""

    def __init__(self, fs: RedisFileSystem, path: str, ttl: int | None = None):
        super().__init__()
        self._fs = fs
        self._path = path
        self._ttl = ttl

    def close(self) -> None:
        if not self.closed:
            self._fs._con.set(self._path, self.getvalue(), ex=self._ttl)
        super().close()
