from functools import cache

from anystore.interface.loader import Loader, LoaderScope
from anystore.interface.lock import Lock
from anystore.interface.queue import Queue
from anystore.interface.rate_limit import RateLimit
from anystore.interface.tags import Tags
from anystore.store import get_store
from anystore.types import Model, Uri


@cache
def get_tags(uri: Uri) -> Tags:
    store = get_store(uri)
    return Tags(store)


@cache
def get_lock(uri: Uri) -> Lock:
    store = get_store(uri)
    return Lock(store)


@cache
def get_queue(uri: Uri, model: Model | None = None) -> Queue:
    store = get_store(uri)
    return Queue(store, model)


@cache
def get_rate_limit(
    uri: Uri, resource: str, limit: int = 100, interval: int = 60, unit: int = 1
) -> RateLimit:
    store = get_store(uri)
    return RateLimit(store, resource, limit, interval, unit)


__all__ = [
    "Loader",
    "LoaderScope",
    "Lock",
    "Queue",
    "RateLimit",
    "Tags",
    "get_lock",
    "get_queue",
    "get_rate_limit",
    "get_tags",
]
