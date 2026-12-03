import asyncio
import json
from datetime import datetime
from unittest.mock import MagicMock

import pytest
from pydantic import BaseModel

from anystore import get_store
from anystore.interface.loader import Loader, LoaderScope, make_etag


class Widget(BaseModel):
    id: str
    name: str


class Gadget(BaseModel):
    id: str
    color: str


class Thing:
    """A non-pydantic type"""

    def __init__(self, id: str, name: str) -> None:
        self.id = id
        self.name = name


@pytest.fixture
def calls() -> dict[str, int]:
    return {"one": 0, "many": 0}


@pytest.fixture
def upstream() -> dict[str, Widget]:
    return {
        "1": Widget(id="1", name="alpha"),
        "2": Widget(id="2", name="beta"),
        "3": Widget(id="3", name="gamma"),
    }


@pytest.fixture
def loader(upstream, calls) -> Loader:
    loader = Loader(get_store("memory:///loader", raise_on_nonexist=False))

    @loader.register(Widget)
    def fetch_widget(id: str) -> Widget | None:
        calls["one"] += 1
        return upstream.get(id)

    return loader


def test_loader_get_rejects_empty_id(loader):
    with pytest.raises(ValueError):
        loader.get(Widget, None)
    with pytest.raises(ValueError):
        loader.get(Widget, "")


def test_loader_get_layers(loader, calls):
    with loader.scope():
        assert loader.get(Widget, "1").name == "alpha"
        assert loader.get(Widget, "1").name == "alpha"
    assert calls["one"] == 1
    # new scope: from the store
    with loader.scope():
        assert loader.get(Widget, "1").name == "alpha"
    assert calls["one"] == 1
    # no scope: from the store
    assert loader.get(Widget, "1").name == "alpha"
    assert calls["one"] == 1


def test_loader_get_without_store(upstream, calls):
    loader = Loader()

    @loader.register(Widget)
    def fetch_widget(id: str) -> Widget | None:
        calls["one"] += 1
        return upstream.get(id)

    with loader.scope():
        assert loader.get(Widget, "1").name == "alpha"
        assert loader.get_many(Widget, ["1", "2"]).keys() == {"1", "2"}
    assert calls["one"] == 2
    assert loader.get(Widget, "1").name == "alpha"
    assert calls["one"] == 3


def test_loader_negative_hit_is_request_local(loader, calls):
    with loader.scope():
        assert loader.get(Widget, "missing") is None
        assert loader.get(Widget, "missing") is None
        assert loader.get_many(Widget, ["missing"]) == {}
    assert calls["one"] == 1
    with loader.scope():
        assert loader.get(Widget, "missing") is None
    assert calls["one"] == 2


def test_loader_scope(loader, calls):
    assert loader._layer() is None
    with loader.scope():
        local = loader._layer()
        loader.get(Widget, "1")
        with loader.scope():
            assert loader._layer() is local
        assert loader._layer() is local
        assert (Widget, "1") in local
    assert loader._layer() is None


def test_loader_scope_maxsize(upstream, calls):
    loader = Loader(maxsize=2)

    @loader.register(Widget)
    def fetch_widget(id: str) -> Widget | None:
        calls["one"] += 1
        return upstream.get(id)

    with loader.scope():
        loader.get_many(Widget, ["1", "2", "3"])
        assert len(loader._layer()) == 2
        loader.get(Widget, "3")
    assert calls["one"] == 4


def test_loader_invalidate(loader, upstream, calls):
    with loader.scope():
        loader.get(Widget, "1")
        loader.get(Widget, "2")
        upstream["1"] = Widget(id="1", name="alpha-prime")
        loader.invalidate(Widget, "1", "2")
        # also dropped from the active request layer
        assert loader.get(Widget, "1").name == "alpha-prime"
    assert calls["one"] == 3
    with pytest.raises(ValueError):
        loader.invalidate(Widget, "")


def test_loader_refresh(loader, upstream, calls):
    with loader.scope():
        assert loader.get(Widget, "1").name == "alpha"
        upstream["1"] = Widget(id="1", name="alpha-refreshed")
        assert loader.refresh(Widget, "1").name == "alpha-refreshed"
        assert loader.get(Widget, "1").name == "alpha-refreshed"
    assert calls["one"] == 2
    assert loader.get(Widget, "1").name == "alpha-refreshed"
    assert calls["one"] == 2
    # gone upstream: dropped from the store
    upstream.pop("1")
    assert loader.refresh(Widget, "1") is None
    assert not loader.store.exists("Widget/1")
    with pytest.raises(ValueError):
        loader.refresh(Widget, "")


def test_loader_flush(loader):
    @loader.register(Gadget)
    def fetch_gadget(id: str) -> Gadget | None:
        return Gadget(id=id, color="red")

    loader.get(Widget, "1")
    loader.get(Gadget, "1")
    loader.flush(Gadget)
    assert list(loader.store.iterate_keys()) == ["Widget/1"]
    # only the loader's own keys are dropped
    loader.store.put("unrelated/queue", 1)
    loader.flush()
    assert list(loader.store.iterate_keys()) == ["unrelated/queue"]


def test_loader_get_many(loader, calls):
    assert loader.get_many(Widget, []) == {}
    assert loader.get_many(Widget, ["", None]) == {}
    res = loader.get_many(Widget, ["3", "missing", "1", "3"])
    assert list(res) == ["3", "1"]
    assert res["3"].name == "gamma"
    assert res["1"].name == "alpha"
    assert calls["one"] == 3


def test_loader_get_many_pairs_ids_with_values(loader, calls):
    # store hits and misses interleaved, each value under its own id
    for i in ("1", "3"):
        loader.get(Widget, i)
    res = loader.get_many(Widget, ["2", "3", "missing", "1"])
    assert {i: w.id for i, w in res.items()} == {"1": "1", "2": "2", "3": "3"}
    assert list(res) == ["2", "3", "1"]
    assert calls["one"] == 4


def test_loader_get_many_layers(loader, calls):
    loader.get(Widget, "1")  # store
    with loader.scope():
        loader.get(Widget, "2")  # store + request layer
        loader.store = MagicMock(wraps=loader.store)
        res = loader.get_many(Widget, ["1", "2", "3"])
        assert list(res) == ["1", "2", "3"]
        # the request layer hit is not read from the store again
        assert loader.store.get_many.call_args.args[0] == ["Widget/1", "Widget/3"]
    assert calls["one"] == 3


def test_loader_get_many_by_requested_id(calls):
    """Objects are keyed by the id they were requested with, not their own"""

    class Resource(BaseModel):
        id: int
        foreign_id: str

    upstream = {"alpha": Resource(id=1, foreign_id="alpha")}
    loader = Loader(get_store("memory:///loader", raise_on_nonexist=False))

    @loader.register(Resource)
    def fetch_resource(id: str) -> Resource | None:
        calls["one"] += 1
        return upstream.get(id)

    assert loader.get_many(Resource, ["alpha"])["alpha"].id == 1
    assert loader.get(Resource, "alpha").id == 1
    assert calls["one"] == 1


def test_loader_get_many_batch_fetch(upstream, calls):
    loader = Loader(get_store("memory:///loader", raise_on_nonexist=False))

    def fetch_widgets(ids: list[str]) -> dict[str, Widget]:
        calls["many"] += 1
        return {i: upstream[i] for i in ids if i in upstream}

    @loader.register(Widget, fetch_many=fetch_widgets)
    def fetch_widget(id: str) -> Widget | None:
        calls["one"] += 1
        return upstream.get(id)

    assert list(loader.get_many(Widget, ["1", "2", "missing"])) == ["1", "2"]
    assert calls == {"one": 0, "many": 1}
    assert list(loader.get_many(Widget, ["1", "2"])) == ["1", "2"]
    assert calls == {"one": 0, "many": 1}


def test_loader_non_pydantic():
    loader = Loader(get_store("memory:///loader", raise_on_nonexist=False))

    @loader.register(
        Thing,
        serialize=lambda t: json.dumps(t.__dict__).encode(),
        deserialize=lambda b: Thing(**json.loads(b)),
    )
    def fetch_thing(id: str) -> Thing | None:
        return Thing(id=id, name="thing")

    assert loader.get(Thing, "1").name == "thing"
    assert json.loads(loader.store.get("Thing/1", serialization_mode="raw")) == {
        "id": "1",
        "name": "thing",
    }
    assert loader.get(Thing, "1").name == "thing"
    assert loader.get_many(Thing, ["1"])["1"].name == "thing"
    assert loader.get_etag(Thing, "1") == loader.get_etag(Thing, "1")


def test_loader_namespace_and_ttl(loader, upstream, tmp_path):
    # a per type ttl needs a backend with per key ttl
    with pytest.raises(ValueError, match="ttl"):
        loader.register(Gadget, ttl=60)
    loader = Loader(get_store(f"sqlite:///{tmp_path}/loader.db"))
    loader.register(Widget)(upstream.get)

    @loader.register(Gadget, ttl=60, namespace="gadgets")
    def fetch_gadget(id: str) -> Gadget | None:
        return Gadget(id=id, color="red")

    loader.store = MagicMock(wraps=loader.store)
    loader.get(Gadget, "foo/stats")
    assert loader.store.put.call_args.args[0] == "gadgets/foo=2Fstats"
    assert loader.store.put.call_args.kwargs["ttl"] == 60
    assert loader.store.put.call_args.kwargs["model"] is Gadget
    loader.get(Widget, "1")
    assert loader.store.put.call_args.args[0] == "Widget/1"
    assert loader.store.put.call_args.kwargs["ttl"] is None


def test_loader_unregistered_type(loader):
    with pytest.raises(KeyError):
        loader.get(Gadget, "1")


def test_loader_etag(loader, upstream):
    etag = loader.get_etag(Widget, "1")
    assert etag.startswith('"') and etag.endswith('"')
    assert len(etag) == 13
    assert loader.get_etag(Widget, "1") == etag
    assert loader.get_etag(Widget, "missing") is None
    upstream["1"] = Widget(id="1", name="alpha-prime")
    loader.invalidate(Widget, "1")
    assert loader.get_etag(Widget, "1") != etag
    # unregistered types are hashed by content
    assert len(loader.compute_etag(Gadget, Gadget(id="x", color="red"))) == 13


def test_loader_register_etag(loader, upstream):
    @loader.register_etag(Widget)
    def widget_etag(obj: Widget) -> str:
        return f"{obj.id}:{obj.name}"

    assert loader.get_etag(Widget, "1") == make_etag(b"1:alpha")


def test_loader_get_many_etag(loader, upstream):
    etag = loader.get_many_etag(Widget, ["1", "2", "3"])
    assert len(etag) == 13
    assert loader.get_many_etag(Widget, ["1", "2", "3"]) == etag
    assert loader.get_many_etag(Widget, ["3", "2", "1"]) != etag
    assert loader.get_many_etag(Widget, ["1", "2", "3"], extra="?q=foo") != etag
    upstream["1"] = Widget(id="1", name="alpha-prime")
    loader.invalidate(Widget, "1")
    assert loader.get_many_etag(Widget, ["1", "2", "3"]) != etag


def test_loader_asgi_scope(loader):
    seen = []

    async def app(scope, receive, send):
        seen.append(loader._layer())
        # sync routes run in a thread with a copy of the context
        seen.append(await asyncio.to_thread(loader._layer))

    middleware = LoaderScope(app, loader=loader)
    asyncio.run(middleware({"type": "http"}, None, None))
    assert seen[0] is not None and seen[1] is seen[0]
    assert loader._layer() is None
    asyncio.run(middleware({"type": "lifespan"}, None, None))
    assert seen[2] is None


def test_loader_ids_are_distinct_keys(loader):
    fetch = MagicMock(side_effect=lambda id: Gadget(id=id, color="red"))
    loader.register(Gadget)(fetch)
    ids = ["a", "a/", "./a", "a/stats", "..", "a/../b", "=2E=2E", "http://x/y", "a*"]
    for _ in range(2):
        for id in ids:
            assert loader.get(Gadget, id).id == id
    assert fetch.call_count == len(ids)
    assert list(loader.get_many(Gadget, ids)) == ids
    assert fetch.call_count == len(ids)


def test_loader_register_validation(loader):
    class Other(BaseModel):
        id: str

    with pytest.raises(ValueError, match="already taken"):
        loader.register(Other, namespace="Widget")
    with pytest.raises(ValueError, match="serialize"):
        loader.register(Thing)
    # fine without a store
    Loader().register(Thing)


def test_loader_store_hit_is_validated(loader):
    class Event(BaseModel):
        id: str
        at: datetime

    @loader.register(Event)
    def fetch_event(id: str) -> Event | None:
        return Event(id=id, at=datetime(2024, 1, 1))

    assert loader.get(Event, "1") == loader.get(Event, "1")
    assert isinstance(loader.get(Event, "1").at, datetime)


def test_loader_non_pydantic_raw():
    loader = Loader(get_store("memory:///loader-raw", raise_on_nonexist=False))
    fetch = MagicMock(side_effect=lambda id: id)
    loader.register(str, serialize=str.encode, deserialize=bytes.decode)(fetch)

    for id in ("123", "null", '{"x": 1}'):
        assert loader.get(str, id) == id
        assert loader.get(str, id) == id
        assert loader.get_many(str, [id]) == {id: id}
    assert fetch.call_count == 3


def test_loader_delete_errors_raise(loader, monkeypatch):
    loader.get(Widget, "1")
    # not cached: nothing to delete
    loader.invalidate(Widget, "missing")

    def fail(path: str) -> None:
        raise ConnectionError(path)

    monkeypatch.setattr(loader.store._fs, "rm_file", fail)
    with pytest.raises(ConnectionError):
        loader.invalidate(Widget, "1")
    with pytest.raises(ConnectionError):
        loader.flush()


def test_loader_scope_ends_for_spawned_tasks(loader, upstream):
    async def background(leave: asyncio.Event) -> list[str]:
        await leave.wait()
        names = [loader.get(Widget, "1").name]
        with loader.scope():
            names.append(loader.get(Widget, "1").name)
        return names

    async def main() -> list[str]:
        leave = asyncio.Event()
        with loader.scope():
            loader.get(Widget, "1")
            task = asyncio.create_task(background(leave))
        upstream["1"] = Widget(id="1", name="alpha-prime")
        loader.invalidate(Widget, "1")
        leave.set()
        return await task

    assert asyncio.run(main()) == ["alpha-prime", "alpha-prime"]


def test_loader_outdated_model_is_a_miss(loader, calls):
    loader.get_many(Widget, ["1", "2"])
    loader.store.put("Widget/1", {"id": "1"})
    assert calls["one"] == 2
    assert loader.get(Widget, "1").name == "alpha"
    assert calls["one"] == 3
    loader.store.put("Widget/1", {"id": "1"})
    assert list(loader.get_many(Widget, ["1", "2"])) == ["1", "2"]
    assert calls["one"] == 4
    assert loader.store.get("Widget/1") == {"id": "1", "name": "alpha"}
