"""
Decorate functions to store results in a configurable cache and retrieve cached
results on next call.

Example:
    ```python
    from anystore import anycache

    @anycache(uri="./local-cache")
    def calculate(data):
        # a very time consuming task
        return result

    # 1. time: slow
    res = calculate(100)

    # 2. time: fast, as now cached
    res = calculate(100)
    ```

The cache key is computed based on the input arguments, but can be configured.

See below for reference details.
"""

import asyncio
import functools
import random
import time
from typing import Any, Callable, Type

from pydantic import BaseModel
from structlog.stdlib import BoundLogger

from anystore.exceptions import DoesNotExist
from anystore.logging import get_logger
from anystore.logic.serialize import Mode
from anystore.settings import Settings
from anystore.store import Store, get_store
from anystore.util.checksum import make_signature_key

log = get_logger(__name__)


def _setup_decorator(**kwargs) -> tuple[Callable, Store]:
    key_func: Callable = kwargs.pop("key_func", None) or make_signature_key
    store: Store = kwargs.pop("store", None) or get_store(**kwargs)
    store = store.model_copy()
    store.default_ttl = kwargs.pop("ttl", None) or store.default_ttl
    for key, value in kwargs.items():
        if key != "uri":
            try:
                setattr(store, key, value)
            except ValueError as e:
                log.error(f"{e.__class__.__name__}: {e}")
    store.raise_on_nonexist = True
    return key_func, store


def _handle_result(key: str, res: Any, store: Store) -> Any:
    value = res
    if store.serialization_func is not None:
        value = store.serialization_func(res)
    if key:
        store.put(key, value, serialization_func=lambda x: x)  # already serialized
    if store.deserialization_func is not None:
        return store.deserialization_func(value)
    return value


def anycache(
    func: Callable[..., Any] | None = None,
    store: Store | None = None,
    model: Type[BaseModel] | None = None,
    model_validate: bool | None = None,
    key_func: Callable[..., str | None] | None = None,
    serialization_mode: Mode | None = "auto",
    serialization_func: Callable | None = None,
    deserialization_func: Callable | None = None,
    ttl: int | None = None,
    use_cache: bool | None = None,
    **store_kwargs: Any,
) -> Callable[..., Any]:
    """
    Cache a function call in a configurable cache backend. By default, the
    default store is used (configured via environment)

    Example:
        ```python
        @anycache(
            store=get_store("redis://localhost"),
            key_func=lambda *args, **kwargs: args[0].upper()
        )
        def compute(*args, **kwargs):
            return "result"
        ```

    Note:
        If the `key_func` returns `None` as the computed cache key, the result
        will not be cached (this can be used to dynamically disable caching
        based on function input)

    See [`anystore.logic.serialize`][anystore.logic.serialize] for serialization reference.

    Args:
        func: The function to wrap
        serialization_mode: "auto", "pickle", "json", "raw"
        serialization_func: Function to use to serialize
        deserialization_func: Function to use to deserialize, takes bytes as input
        model: Pydantic model to use for serialization from a json bytes string
        model_validate: When ``model`` is set, controls whether pydantic
            validators run on cached payloads. ``True`` (default) runs
            full validation; ``False`` calls ``model.model_construct``
            to skip validators on a hot read path.
        key_func: Function to compute the cache key
        ttl: Key ttl for supported backends
        use_cache: Lookup cache, results are always stored. Defaults to
            the `CACHE` setting (on) at decoration time
        **store_kwargs: Any other store options or backend specific
            configuration to pass through

    Returns:
        Callable: The decorated function
    """
    if use_cache is None:
        use_cache = Settings().use_cache
    key_func, store = _setup_decorator(
        store=store,
        key_func=key_func,
        serialization_mode=serialization_mode,
        serialization_func=serialization_func,
        deserialization_func=deserialization_func,
        model=model,
        ttl=ttl,
        **store_kwargs,
    )

    def _decorator(func):
        @functools.wraps(func)
        def _inner(*args, **kwargs):
            key = key_func(*args, **kwargs)
            try:
                if key is not None and use_cache:
                    return store.get(key, model_validate=model_validate)
                raise DoesNotExist
            except DoesNotExist:
                res = func(*args, **kwargs)
                return _handle_result(key, res, store)

        return _inner

    if func is None:
        return _decorator
    return _decorator(func)


def async_anycache(func=None, **kwargs):
    """
    Async implementation of the [@anycache][anystore.decorators.anycache]
    decorator
    """
    use_cache = kwargs.pop("use_cache", None)
    if use_cache is None:
        use_cache = Settings().use_cache
    model_validate = kwargs.pop("model_validate", None)
    key_func, store = _setup_decorator(**kwargs)

    def _decorator(func):
        @functools.wraps(func)
        async def _inner(*args, **kwargs):
            key = key_func(*args, **kwargs)
            try:
                if key is not None and use_cache:
                    return store.get(key, model_validate=model_validate)
                raise DoesNotExist
            except DoesNotExist:
                res = await func(*args, **kwargs)
                return _handle_result(key, res, store)

        return _inner

    if func is None:
        return _decorator
    return _decorator(func)


def _on_error(
    e: Exception,
    retry: int,
    logger: BoundLogger | None,
    max_retries: float | None,
    backoff_factor: int | None,
    backoff_random: bool | None,
    do_raise: bool | None,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> float | None:
    """Log a failed try (called in its `except` block). Returns the seconds to
    wait before the next one, or `None` once the retries are used up."""
    _log = logger or log
    retries = max_retries or 1
    msg = f"{e.__class__.__name__}: {e}"
    if retry < retries:
        backoff: float = retry + random.random() if backoff_random else retry
        backoff = backoff ** (backoff_factor or 2)
        _log.warning(
            msg,
            retry=retry,
            max_retries=retries,
            backoff=backoff,
            args=args,
            kwargs=kwargs,
        )
        return backoff
    if not do_raise:
        # swallowed here, so this is the only place it can be reported
        _log.error(
            f"{msg} [MAX RETRIES REACHED]",
            exc_info=e,
            retry=retry,
            args=args,
            kwargs=kwargs,
        )
    elif retries > 1:
        _log.warning(f"{msg} [MAX RETRIES REACHED]", retry=retry)
    return None


def error_handler(
    func: Callable[..., Any] | None = None,
    logger: BoundLogger | None = None,
    max_retries: float | None = 1,
    backoff_factor: int | None = 2,
    backoff_random: bool | None = True,
    do_raise: bool | None = True,
) -> Callable[..., Any]:
    """
    Retry a function on exceptions with increasing backoff. After `max_retries`
    the exception is raised, or with `do_raise=False` logged as an error (and
    reported to Sentry, if configured) and `None` returned.

    Example:
        ```python
        @error_handler(max_retries=3)
        def compute(*args, **kwargs):
            return "result"
        ```

    Args:
        func: The function to wrap
        logger: An optional `BoundLogger` instance to use as the error logger
        max_retries: Maximum tries
        backoff_factor: Increase backoff seconds by this power
        backoff_random: Calculate a bit of randomness for backoff seconds
        do_raise: Raise the exception after the last try

    Returns:
        Callable: The decorated function
    """

    def _decorator(func):
        @functools.wraps(func)
        def _inner(*args, **kwargs):
            retry = 0
            while True:
                retry += 1
                try:
                    return func(*args, **kwargs)
                except Exception as e:
                    backoff = _on_error(
                        e,
                        retry,
                        logger,
                        max_retries,
                        backoff_factor,
                        backoff_random,
                        do_raise,
                        args,
                        kwargs,
                    )
                    if backoff is None:
                        if do_raise:
                            raise
                        return None
                time.sleep(backoff)

        return _inner

    if func is None:
        return _decorator
    return _decorator(func)


def async_error_handler(
    func: Callable[..., Any] | None = None,
    logger: BoundLogger | None = None,
    max_retries: float | None = 1,
    backoff_factor: int | None = 2,
    backoff_random: bool | None = True,
    do_raise: bool | None = True,
) -> Callable[..., Any]:
    """
    Async implementation of the
    [@error_handler][anystore.decorators.error_handler] decorator
    """

    def _decorator(func):
        @functools.wraps(func)
        async def _inner(*args, **kwargs):
            retry = 0
            while True:
                retry += 1
                try:
                    return await func(*args, **kwargs)
                except Exception as e:
                    backoff = _on_error(
                        e,
                        retry,
                        logger,
                        max_retries,
                        backoff_factor,
                        backoff_random,
                        do_raise,
                        args,
                        kwargs,
                    )
                    if backoff is None:
                        if do_raise:
                            raise
                        return None
                await asyncio.sleep(backoff)

        return _inner

    if func is None:
        return _decorator
    return _decorator(func)
