"""
# Loader

A typed read-through cache for objects that live in an upstream backend
(database, search index, api). A lookup walks up to three layers:

1. a per-request dict, active only inside `Loader.scope()` (e.g. an http
   request via `LoaderScope`)
2. the persistent `Store`, if the loader has one
3. the fetch function registered for the object's type

Upstream misses are remembered in the request layer only, never in the store.

Example:
    ```python
    from anystore import get_store
    from anystore.interface.loader import Loader

    loader = Loader(get_store("redis://localhost/0/my-app/loader"))

    @loader.register(User, ttl=3600)
    def fetch_user(user_id: str) -> User | None:
        return db.get_user(user_id)

    with loader.scope():
        user = loader.get(User, "1")
        users = loader.get_many(User, ["1", "2"])  # "1" from the request layer
    ```
"""

import base64
import contextlib
from collections.abc import (
    Awaitable,
    Callable,
    Iterable,
    Iterator,
    Mapping,
    MutableMapping,
)
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from hashlib import blake2b
from typing import Any, Generic, Self, TypeVar
from urllib.parse import quote

from pydantic import BaseModel, ValidationError

from anystore.logic.serialize import Mode, to_store
from anystore.store import Store

T = TypeVar("T")
F = TypeVar("F", bound=Callable[..., str])

FetchOne = Callable[[str], T | None]
FetchMany = Callable[[list[str]], Mapping[str, T]]

Scope = MutableMapping[str, Any]
Receive = Callable[[], Awaitable[MutableMapping[str, Any]]]
Send = Callable[[MutableMapping[str, Any]], Awaitable[None]]
ASGIApp = Callable[[Scope, Receive, Send], Awaitable[None]]

ETAG_DIGEST_SIZE = 8


def make_etag(data: bytes) -> str:
    """An opaque, quoted (RFC 7232) etag: 8 bytes blake2b as url-safe base64."""
    digest = blake2b(data, digest_size=ETAG_DIGEST_SIZE).digest()
    return f'"{base64.urlsafe_b64encode(digest).rstrip(b"=").decode()}"'


def _get_model(kind: type[Any]) -> type[BaseModel] | None:
    if isinstance(kind, type) and issubclass(kind, BaseModel):
        return kind
    return None


@dataclass
class _Layer:
    data: dict[tuple[type[Any], str], Any] = field(default_factory=dict)
    active: bool = True


@dataclass(frozen=True)
class Registration(Generic[T]):
    fetch_one: FetchOne[T]
    fetch_many: FetchMany[T] | None
    namespace: str
    ttl: int | None
    model: type[BaseModel] | None
    serialize: Callable[[T], bytes] | None
    deserialize: Callable[[bytes], T] | None


class Loader:
    """
    Typed read-through cache with a registry of fetch functions per type.

    Args:
        store: Persistent store for fetched objects, `None` for the request
            layer only
        maxsize: Maximum number of objects the request layer holds, further
            objects are still returned but not remembered
    """

    def __init__(
        self, store: Store[Any, Any] | None = None, maxsize: int = 10_000
    ) -> None:
        self.store = store
        self.maxsize = maxsize
        self._registry: dict[type[Any], Registration[Any]] = {}
        self._etags: dict[type[Any], Callable[[Any], str]] = {}
        self._local: ContextVar[_Layer | None] = ContextVar(
            f"anystore_loader_{id(self)}", default=None
        )

    def register(
        self,
        kind: type[T],
        *,
        fetch_many: FetchMany[T] | None = None,
        ttl: int | None = None,
        namespace: str | None = None,
        serialize: Callable[[T], bytes] | None = None,
        deserialize: Callable[[bytes], T] | None = None,
    ) -> Callable[[FetchOne[T]], FetchOne[T]]:
        """
        Decorator to register the fetch function for a type.

        Example:
            ```python
            @loader.register(User, fetch_many=fetch_users, ttl=3600)
            def fetch_user(user_id: str) -> User | None:
                ...
            ```

        Args:
            kind: The type to load. Pydantic models are (de)serialized via
                the store's `model` handling
            fetch_many: Batch fetch function returning the found objects
                keyed by the requested id, otherwise `get_many` calls the
                decorated function per id
            ttl: Store ttl for this type, defaults to the store's default.
                Only for backends with per key ttl (redis, sql)
            namespace: Store key prefix, defaults to the type name. Must be
                unique per loader
            serialize: Serialize a non-pydantic object to bytes, required
                for such types if the loader has a store
            deserialize: Deserialize bytes to a non-pydantic object, required
                for such types if the loader has a store

        Returns:
            The decorator, which returns the fetch function unchanged
        """
        model = _get_model(kind)
        namespace = namespace or kind.__name__
        for other, reg in self._registry.items():
            if other is not kind and reg.namespace == namespace:
                raise ValueError(
                    f"Loader namespace `{namespace}` is already taken by "
                    f"`{other.__module__}.{other.__qualname__}`"
                )
        has_funcs = serialize is not None and deserialize is not None
        if self.store is not None and model is None and not has_funcs:
            raise ValueError(
                f"`{kind.__name__}` is not a pydantic model, register it "
                "with `serialize` and `deserialize`"
            )

        if ttl and self.store is not None:
            if not getattr(self.store._fs, "native_ttl", False):
                raise ValueError(
                    f"`{self.store.uri}` has no per key ttl, set `default_ttl` "
                    "on the store instead"
                )

        def decorator(fetch_one: FetchOne[T]) -> FetchOne[T]:
            self._registry[kind] = Registration(
                fetch_one=fetch_one,
                fetch_many=fetch_many,
                namespace=namespace,
                ttl=ttl,
                model=model,
                serialize=serialize,
                deserialize=deserialize,
            )
            return fetch_one

        return decorator

    def register_etag(self, kind: type[Any]) -> Callable[[F], F]:
        """
        Decorator to register an etag seed function for a type, e.g. one
        returning a version string such as `f"{obj.id}:{obj.updated_at}"`.
        The seed is hashed into an opaque etag. Without one, the etag is the
        hash of the serialized object.
        """

        def decorator(func: F) -> F:
            self._etags[kind] = func
            return func

        return decorator

    @contextmanager
    def scope(self) -> Iterator[Self]:
        """
        Activate the request layer for the current context (thread or task).
        Nested scopes share the outer one.
        """
        if self._layer() is not None:
            yield self
            return
        layer = _Layer()
        token = self._local.set(layer)
        try:
            yield self
        finally:
            # tasks and threads started inside keep a copy of the context
            layer.active = False
            self._local.reset(token)

    def get(self, kind: type[T], id: str) -> T | None:
        """Get an object by id, `None` if upstream doesn't have it."""
        if not id:
            raise ValueError(f"Loader.get({kind.__name__}, ...) requires an id")
        local = self._layer()
        if local is not None and (kind, id) in local:
            return local[(kind, id)]  # type: ignore[no-any-return]
        reg = self._registry[kind]
        obj = self._read(reg, id)
        if obj is None:
            obj = reg.fetch_one(id)
            if obj is not None:
                self._write(reg, id, obj)
        self._remember(kind, id, obj)
        return obj

    def get_many(self, kind: type[T], ids: Iterable[str]) -> dict[str, T]:
        """Get the found objects by id, in the order of `ids`."""
        ids = list(dict.fromkeys(i for i in ids if i))
        reg = self._registry[kind]
        local = self._layer() or {}
        found: dict[str, T | None] = {
            i: local[(kind, i)] for i in ids if (kind, i) in local
        }
        missing = [i for i in ids if i not in found]
        if missing and self.store is not None:
            keys = {self._key(reg, i): i for i in missing}
            try:
                stored = self.store.get_many(
                    list(keys),
                    serialization_mode=self._mode(reg),
                    model=reg.model,
                    deserialization_func=reg.deserialize,
                )
                found.update({keys[key]: obj for key, obj in stored.items()})
            except ValidationError:
                # the batch fails as a whole, find the outdated ones per id
                for i in missing:
                    if (obj := self._read(reg, i)) is not None:
                        found[i] = obj
            missing = [i for i in missing if i not in found]
        if missing:
            fetched = self._fetch_many(reg, missing)
            for i in missing:
                obj = fetched.get(i)
                if obj is not None:
                    self._write(reg, i, obj)
                found[i] = obj
        for i in ids:
            if (kind, i) not in local:
                self._remember(kind, i, found[i])
        return {i: obj for i in ids if (obj := found[i]) is not None}

    def refresh(self, kind: type[T], id: str) -> T | None:
        """Fetch an object from upstream and replace (or drop) the cached one."""
        if not id:
            raise ValueError(f"Loader.refresh({kind.__name__}, ...) requires an id")
        reg = self._registry[kind]
        obj = reg.fetch_one(id)
        if obj is None:
            self._delete(reg, id)
        else:
            self._write(reg, id, obj)
        self._forget(kind, id)
        self._remember(kind, id, obj)
        return obj

    def invalidate(self, kind: type[Any], *ids: str) -> None:
        """Drop objects from the store and the request layer."""
        reg = self._registry[kind]
        for id in ids:
            if not id:
                raise ValueError(
                    f"Loader.invalidate({kind.__name__}, ...) requires an id"
                )
            self._delete(reg, id)
            self._forget(kind, id)

    def flush(self, kind: type[Any] | None = None) -> None:
        """Drop all objects (of one type) from the store and the request layer."""
        local = self._layer()
        if local is not None:
            for local_key in [k for k in local if kind is None or k[0] is kind]:
                local.pop(local_key)
        if self.store is None:
            return
        kinds = list(self._registry) if kind is None else [kind]
        for namespace in {self._registry[k].namespace for k in kinds}:
            for key in list(self.store.iterate_keys(prefix=namespace)):
                with contextlib.suppress(FileNotFoundError):
                    self.store.delete(key)

    def compute_etag(self, kind: type[T], obj: T) -> str:
        """The etag of an object, from its registered seed function or content."""
        func = self._etags.get(kind)
        if func is not None:
            return make_etag(func(obj).encode())
        reg = self._registry.get(kind)
        serialize = reg.serialize if reg is not None else None
        return make_etag(
            to_store(obj, serialization_func=serialize, model=_get_model(kind))
        )

    def get_etag(self, kind: type[Any], id: str) -> str | None:
        """The etag of an object by id, `None` if upstream doesn't have it."""
        obj = self.get(kind, id)
        if obj is None:
            return None
        return self.compute_etag(kind, obj)

    def get_many_etag(self, kind: type[Any], ids: list[str], extra: str = "") -> str:
        """
        A combined etag for a list of objects, plus an `extra` discriminator
        (e.g. the query string). Missing objects count as empty.
        """
        objs = self.get_many(kind, ids)
        parts = [self.compute_etag(kind, objs[i]) if i in objs else "" for i in ids]
        if extra:
            parts.append(extra)
        return make_etag("\n".join(parts).encode())

    @staticmethod
    def _key(reg: Registration[Any], id: str) -> str:
        # one path segment per id, so no two ids normalize to the same key.
        # `=` instead of `%`, as stores validate the percent-decoded key, too
        segment = quote(id, safe="").replace("%", "=")
        if not segment.strip("."):
            segment = segment.replace(".", "=2E")
        return f"{reg.namespace}/{segment}"

    def _layer(self) -> dict[tuple[type[Any], str], Any] | None:
        layer = self._local.get()
        return layer.data if layer is not None and layer.active else None

    @staticmethod
    def _mode(reg: Registration[Any]) -> Mode | None:
        # (de)serialize functions own the bytes, keep the store's mode off
        return None if reg.model is not None else "raw"

    def _read(self, reg: Registration[T], id: str) -> T | None:
        if self.store is None:
            return None
        # an object stored under an outdated model is a miss
        with contextlib.suppress(ValidationError):
            return self.store.get(  # type: ignore[no-any-return]
                self._key(reg, id),
                raise_on_nonexist=False,
                serialization_mode=self._mode(reg),
                model=reg.model,
                deserialization_func=reg.deserialize,
            )
        return None

    def _write(self, reg: Registration[T], id: str, obj: T) -> None:
        if self.store is not None:
            self.store.put(
                self._key(reg, id),
                obj,
                serialization_mode=self._mode(reg),
                model=reg.model,
                serialization_func=reg.serialize,
                ttl=reg.ttl,
            )

    def _delete(self, reg: Registration[Any], id: str) -> None:
        if self.store is not None:
            with contextlib.suppress(FileNotFoundError):
                self.store.delete(self._key(reg, id))

    def _fetch_many(self, reg: Registration[T], ids: list[str]) -> Mapping[str, T]:
        if reg.fetch_many is not None:
            return reg.fetch_many(ids)
        return {i: obj for i in ids if (obj := reg.fetch_one(i)) is not None}

    def _remember(self, kind: type[Any], id: str, obj: Any) -> None:
        local = self._layer()
        if local is not None and len(local) < self.maxsize:
            local[(kind, id)] = obj

    def _forget(self, kind: type[Any], id: str) -> None:
        local = self._layer()
        if local is not None:
            local.pop((kind, id), None)


class LoaderScope:
    """
    ASGI middleware that runs each http request inside `loader.scope()`.

    Example:
        ```python
        app.add_middleware(LoaderScope, loader=loader)
        ```
    """

    def __init__(self, app: ASGIApp, loader: Loader) -> None:
        self.app = app
        self.loader = loader

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        with self.loader.scope():
            await self.app(scope, receive, send)
