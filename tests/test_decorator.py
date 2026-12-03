import asyncio
import time
from datetime import datetime

import pytest

from anystore.decorators import (
    anycache,
    async_anycache,
    async_error_handler,
    error_handler,
)
from anystore.model import BaseModel
from anystore.store import get_store
from anystore.util.checksum import make_signature_key


def test_decorator(tmp_path):
    @anycache(uri=tmp_path)
    def get_data(*args, **kwargs):
        return "data"

    store = get_store(uri=tmp_path, raise_on_nonexist=False)
    key = make_signature_key("x")
    assert store.get(key) is None
    assert get_data("x") == "data"
    assert store.get(key) == "data"

    # store as arg, custom key func
    @anycache(store=store, key_func=lambda *args, **kwargs: args[0].upper())
    def get_data2(*args, **kwargs):
        return "data2"

    assert store.get("X") is None
    assert get_data2("x") == "data2"
    assert store.get("X") == "data2"

    # not yet existing store
    @anycache(uri=tmp_path / "foo", key_func=lambda x: x)
    def get_data3(data):
        return data

    assert get_data3("bar") == "bar"
    assert (tmp_path / "foo" / "bar").exists()

    # custom serialize function
    @anycache(uri=tmp_path, serialization_func=list)
    def get_data4(x):
        yield from range(x)

    assert get_data4(5) == [0, 1, 2, 3, 4]
    # now from cache:
    assert get_data4(5) == [0, 1, 2, 3, 4]

    # model
    class Model(BaseModel):
        data: int

    @anycache(uri=tmp_path, model=Model)
    def get_data5(x: int) -> Model:
        return Model(data=x)

    model = get_data5(1)
    cached = get_data5(1)
    assert model.data == cached.data == 1
    assert isinstance(cached, Model)

    @anycache(store=store, model=Model)
    def get_data6(x: int) -> Model:
        return Model(data=x)

    model = get_data6(1)
    cached = get_data6(1)
    assert model.data == cached.data == 1
    assert isinstance(cached, Model)


def test_decorator_no_args(monkeypatch):
    monkeypatch.delenv("ANYSTORE_YAML_URI")

    # without args
    @anycache
    def get_data5(x):
        return x

    assert get_data5(5) == 5
    # now from cache:
    assert get_data5(5) == 5


@pytest.mark.asyncio
async def test_decorator_async(monkeypatch):
    monkeypatch.delenv("ANYSTORE_YAML_URI")

    @async_anycache
    async def get_data6(x):
        await asyncio.sleep(1)
        return x

    assert await get_data6(6) == 6
    # now from cache:
    assert await get_data6(6) == 6


@pytest.mark.asyncio
async def test_decorator_async_use_cache(tmp_path):
    calls = []

    @async_anycache(uri=tmp_path / "cached")
    async def cached(x):
        calls.append(x)
        return x

    assert await cached(1) == 1
    assert await cached(1) == 1
    assert calls == [1]

    @async_anycache(uri=tmp_path / "uncached", use_cache=False)
    async def uncached(x):
        calls.append(x)
        return x

    assert await uncached(2) == 2
    assert await uncached(2) == 2
    assert calls == [1, 2, 2]


@pytest.mark.asyncio
async def test_decorator_model_validate(tmp_path):
    class Strict(BaseModel):
        n: int

    def make(decorator, validate):
        @decorator(
            uri=tmp_path, model=Strict, model_validate=validate, key_func=lambda: "k"
        )
        def get():
            return Strict(n=1)

        @decorator(
            uri=tmp_path, model=Strict, model_validate=validate, key_func=lambda: "k"
        )
        async def aget():
            return Strict(n=1)

        return aget if decorator is async_anycache else get

    get_store(tmp_path).put("k", {"n": "invalid"})
    assert make(anycache, False)().n == "invalid"
    assert (await make(async_anycache, False)()).n == "invalid"
    with pytest.raises(ValueError):
        make(anycache, True)()
    with pytest.raises(ValueError):
        await make(async_anycache, None)()


def test_decorator_cache_disabled(monkeypatch):
    monkeypatch.delenv("ANYSTORE_YAML_URI")

    @anycache
    def get_result(x):
        return datetime.now().isoformat()

    res = get_result(1)
    assert res == get_result(1)  # cached

    @anycache(use_cache=False)
    def get_result2(x):
        return datetime.now().isoformat()

    new_res = get_result2(1)
    assert res < new_res  # not cached
    assert new_res == get_result(1)  # but new value now stored in cache

    # same via env, read when the function is decorated
    monkeypatch.setenv("CACHE", "0")

    @anycache
    def get_result3(x):
        return datetime.now().isoformat()

    assert get_result3(1) < get_result3(1)

    monkeypatch.setenv("CACHE", "1")

    @anycache
    def get_result4(x):
        return datetime.now().isoformat()

    assert get_result4(1) == get_result4(1)


def test_decorator_error_handler(monkeypatch):
    sleeps: list[float] = []
    monkeypatch.setattr(time, "sleep", sleeps.append)
    tries = 0

    @error_handler(max_retries=3)
    def error():
        nonlocal tries
        tries += 1
        raise ValueError("boom")

    with pytest.raises(ValueError, match="boom"):
        error()
    assert tries == 3
    # no wait after the last try
    assert len(sleeps) == 2
    assert 1 <= sleeps[0] < 4  # (1.x)²
    assert 4 <= sleeps[1] < 9  # (2.x)²

    @error_handler(max_retries=2)
    def flaky():
        nonlocal tries
        tries += 1
        if tries < 5:
            raise ValueError("boom")
        return "ok"

    assert flaky() == "ok"

    @error_handler(do_raise=False)
    def swallowed():
        raise ValueError("boom")

    assert swallowed() is None


@pytest.mark.asyncio
async def test_decorator_async_error_handler(monkeypatch):
    sleeps: list[float] = []

    async def _sleep(seconds: float) -> None:
        sleeps.append(seconds)

    monkeypatch.setattr(asyncio, "sleep", _sleep)
    tries = 0

    @async_error_handler(max_retries=2)
    async def error():
        nonlocal tries
        tries += 1
        raise ValueError("boom")

    with pytest.raises(ValueError, match="boom"):
        await error()
    assert tries == 2
    assert len(sleeps) == 1

    @async_error_handler(do_raise=False)
    async def swallowed():
        raise ValueError("boom")

    assert await swallowed() is None
