import time
from datetime import datetime, timezone
from unittest.mock import MagicMock

import fsspec
import pytest
from fsspec.implementations.http import HTTPFileSystem
from fsspec.implementations.local import LocalFileSystem
from fsspec.implementations.memory import MemoryFileSystem
from putfs.client.fs import PutFSFileSystem
from rigour.mime import PLAIN
from s3fs.core import S3FileSystem

from anystore.exceptions import DoesNotExist
from anystore.fs.local import AnyLocalFileSystem
from anystore.fs.redis import RedisFileSystem
from anystore.fs.sql import SqlFileSystem
from anystore.io import smart_read
from anystore.logic.uri import join_uri
from anystore.model import StoreModel
from anystore.store import Store, get_store
from anystore.util.checksum import DEFAULT_HASH_ALGORITHM


def _test_store(fixtures_path, uri: str, literal_percent: bool = True) -> bool:
    """Generic store test.

    `literal_percent=False` for backends whose client sends `%XX` in a key to
    the server as is (putfs), so `foo%20bar` and `foo bar` are the same key.
    """
    store = get_store(uri=uri)
    assert isinstance(store, Store)
    key = "test"
    store.put(key, "foo")
    assert store.get(key) == "foo"
    assert store.get(key, mode="r") == "foo"

    store.put("seri", "HELLO", serialization_func=lambda x: x.lower().encode())
    assert store.get("seri") == "hello"

    # overwrite
    store.put(key, False)
    assert store.get(key) is False

    store.put("other", None)
    assert store.get("other") is None
    store.put("foo/bar/baz", 1)
    assert store.get("foo/bar/baz") == 1
    assert store.exists("foo/bar/baz") is True

    # touch
    store.touch("touched")
    assert store.exists("touched")

    # non existing key
    with pytest.raises(DoesNotExist):
        store.get("nothing")
    assert store.get("nothing", raise_on_nonexist=False) is None
    assert store.exists("nothing") is False

    # batched read: missing keys omitted, in the order asked for
    assert store.get_many(["foo/bar/baz", "nothing", key]) == {
        "foo/bar/baz": 1,
        key: False,
    }
    assert list(store.get_many([key, "foo/bar/baz"])) == [key, "foo/bar/baz"]

    # invalid key
    with pytest.raises(ValueError):
        store.get("/foo/bar")
    with pytest.raises(ValueError):
        store.get("file:///foo")
    with pytest.raises(ValueError):
        store.get("https://example.org/foo")
    with pytest.raises(ValueError):
        store.get("")

    # iterate
    keys = [k for k in store.iterate_keys()]
    assert len(keys) == 5
    assert all(store.exists(k) for k in keys)
    keys = [k for k in store.iterate_keys("foo")]
    assert keys[0] == "foo/bar/baz"
    assert len(keys) == 1
    keys = [k for k in store.iterate_keys("foo/bar")]
    assert len(keys) == 1
    assert keys[0] == "foo/bar/baz"
    # exclude prefix
    keys = [k for k in store.iterate_keys(exclude_prefix="test")]
    assert len(keys) == 4
    assert "foo/bar/baz" in keys
    keys = [k for k in store.iterate_keys(exclude_prefix="foo/bar")]
    assert len(keys) == 4
    keys = [k for k in store.iterate_keys(prefix="foo", exclude_prefix="foo/bar")]
    assert len(keys) == 0
    # depth: `foo/bar/baz` is the only key deeper than one segment
    keys = [k for k in store.iterate_keys(depth=1)]
    assert len(keys) == 4
    assert "foo/bar/baz" not in keys
    keys = [k for k in store.iterate_keys(depth=2)]
    assert len(keys) == 4
    keys = [k for k in store.iterate_keys(depth=3)]
    assert len(keys) == 5
    assert "foo/bar/baz" in keys
    # depth counts from `prefix`, not from the store root
    keys = [k for k in store.iterate_keys(prefix="foo", depth=1)]
    assert len(keys) == 0
    keys = [k for k in store.iterate_keys(prefix="foo", depth=2)]
    assert keys == ["foo/bar/baz"]
    # depth combines with the other filters
    keys = [k for k in store.iterate_keys(depth=3, exclude_prefix="foo")]
    assert len(keys) == 4
    # glob
    keys = [k for k in store.iterate_keys(glob="*/bar/*")]
    assert len(keys) == 1
    assert keys[0] == "foo/bar/baz"
    keys = [k for k in store.iterate_keys(glob="**/baz")]
    assert len(keys) == 1
    assert keys[0] == "foo/bar/baz"
    keys = [k for k in store.iterate_keys(prefix="foo", glob="**/baz")]
    assert len(keys) == 1
    assert keys[0] == "foo/bar/baz"

    # glob for "child" stores (eg: s3://bucket/path)
    if not store.is_sql:
        _store = get_store(join_uri(store.uri, "foo"))
        keys = [k for k in _store.iterate_keys()]
        assert len(keys) == 1
        assert keys[0] == "bar/baz"
        assert _store.get("bar/baz") == 1
        keys = [k for k in _store.iterate_keys(glob="**/baz")]
        assert len(keys) == 1
        assert keys[0] == "bar/baz"
        assert _store.get("bar/baz") == 1

    # pop
    store.put("popped", 1)
    assert store.pop("popped") == 1
    assert store.get("popped", raise_on_nonexist=False) is None

    # delete
    store.put("to_delete", 1)
    assert store.exists("to_delete")
    store.delete("to_delete")
    assert not store.exists("to_delete")
    assert (
        store.pop("seri", deserialization_func=lambda x: x.decode().upper()) == "HELLO"
    )
    assert not store.exists("seri")

    # ttl
    # some backends support per key ttl
    if isinstance(store._fs, (RedisFileSystem, SqlFileSystem)):
        store.put("expired", 1, ttl=1)
        assert store.get("expired") == 1
        time.sleep(1)
        assert store.get("expired", raise_on_nonexist=False) is None
    # global store ttl
    # (on a copy: `store` is the shared `get_store` cache instance)
    ttl_store = store.model_copy(update={"default_ttl": 1})
    ttl_store.put("expired", 1)
    assert ttl_store.get("expired") == 1
    time.sleep(1)
    assert ttl_store.get("expired", raise_on_nonexist=False) is None

    # checksum
    assert DEFAULT_HASH_ALGORITHM == "sha256"
    md5sum = "6d484beb4162b026abc7cfea019acbd1"
    sha1sum = "ed3141878ed32d8a1d583e7ce7de323118b933d3"
    sha256sum = "edd1eae3d9703439752a14e742afd563739988fe057ff10843cc61542065e3b1"
    lorem = smart_read(fixtures_path / "lorem.txt")
    store.put("data.txt", lorem)
    assert store.checksum("data.txt") == sha256sum
    assert store.checksum("data.txt", algorithm="sha1") == sha1sum
    assert store.checksum("data.txt", "md5") == md5sum
    assert store.info("data.txt").mimetype == "text/plain"

    # info (stats)
    store.put("lorem2/ipsum.pdf", lorem)
    info = store.info("lorem2/ipsum.pdf")
    assert info.name == "ipsum.pdf"
    assert info.store == store.uri
    assert info.key == "lorem2/ipsum.pdf"
    assert info.size == 296
    assert info.uri.startswith(str(store.uri))
    assert info.uri.endswith("lorem2/ipsum.pdf")
    if info.created_at is not None:
        assert info.created_at.date() == datetime.now(timezone.utc).date()
    if info.updated_at is not None:
        assert info.updated_at.date() == datetime.now(timezone.utc).date()

    # streaming io
    lorem = smart_read(fixtures_path / "lorem.txt", mode="r")
    with store.open("lorem.txt", "wb") as o:
        with open(fixtures_path / "lorem.txt", "rb") as i:
            o.write(i.read())
    assert store.get("lorem.txt") == lorem
    with store.open("lorem.txt", "r") as i:
        assert i.read() == lorem
    with store.open("lorem.txt", "rb") as i:
        assert i.read() == lorem.encode()
    with store.open("lorem2.txt", "w") as o:
        o.write(lorem)
    assert store.get("lorem2.txt") == lorem
    tested = False
    for ix, line in enumerate(store.stream("lorem.txt", mode="r")):
        if ix == 1:
            assert line.startswith("tempor")
            tested = True
            break
    assert tested

    # keys are not unquoted: a literal `%XX` is part of the key
    store.put("foo bar", "baz")
    assert store.get("foo bar") == "baz"
    store.put("foo%20bar", 1)
    assert store.get("foo%20bar") == 1
    store.put("100%25", 2)
    assert store.get("100%25") == 2
    if literal_percent:
        assert store.get("foo bar") == "baz"
        assert not store.exists("100%")
        keys = set(store.iterate_keys())
        assert {"foo bar", "foo%20bar", "100%25"} <= keys

    # handling of none
    store = store.model_copy(update={"store_none_values": False})
    store.put("nothing", None)
    assert not store.exists("nothing")
    store.put("nothing", 1)
    assert store.exists("nothing")

    # handling of CURRENT (".")
    store.put("special/current/.", "test")
    assert store.get("special/current") == "test"
    assert store.get("special/current/") == "test"
    assert store.get("special/current/.") == "test"

    # handling of PARENT (".."): only a whole segment is a traversal
    store.put("special/parent/c.../d.txt", "test")
    assert store.get("special/parent/c.../d.txt") == "test"
    keys = set(store.iterate_keys(prefix="special/parent/c..."))
    assert keys == {"special/parent/c.../d.txt"}
    for key in ("..", "special/..", "special/../x"):
        with pytest.raises(ValueError):
            store.put(key, "test")

    return True


@pytest.mark.usefixtures("s3_bucket")
def test_store_s3(fixtures_path):
    assert _test_store(fixtures_path, "s3://anystore")


def test_store_redis(fixtures_path):
    assert _test_store(fixtures_path, "redis://localhost")


def test_store_redis_prefix():
    store = get_store("redis://localhost/test-prefix")
    store.put("foo", "bar")
    assert store.get("foo") == "bar"
    assert store.exists("foo")
    # the value lives under the prefixed backend key
    assert store._fs.exists("test-prefix/foo")
    assert list(store.iterate_keys()) == ["foo"]
    # a store without the prefix doesn't see the key
    plain = get_store("redis://localhost")
    assert not plain.exists("foo")
    store.delete("foo")
    assert not store.exists("foo")


def test_store_redis_native_ttl(monkeypatch):
    # redis expires keys itself, so a read is a single GET even with a default ttl
    store = get_store("redis://localhost/test-ttl", default_ttl=60)
    store.put("foo", "bar")
    store.put("baz", "qux")
    con = MagicMock(wraps=store._fs._con)
    monkeypatch.setattr(store._fs, "_con", con)
    assert store.get("foo") == "bar"
    assert store.get_many(["foo", "missing", "baz"]) == {"foo": "bar", "baz": "qux"}
    assert con.get.call_count == 1
    assert con.mget.call_count == 1
    assert not con.exists.called
    assert not con.strlen.called


def test_store_get_many_magic_keys():
    store = get_store("memory:///magic")
    store.put("a[1]", 1)
    store.put("a*", 2)
    store.put("b", 3)
    assert store.get_many(["a[1]", "a*", "missing"]) == {"a[1]": 1, "a*": 2}


def test_store_get_many_nothing_to_read(tmp_path):
    for uri in ("memory:///get-many-empty", tmp_path / "empty"):
        store = get_store(uri, default_ttl=60)
        assert store.get_many([]) == {}
        assert store.get_many(["missing", "missing2"]) == {}


def test_store_get_many_read_error(tmp_path):
    store = get_store(tmp_path)
    store.put("a", 1)
    store.put("dir/b", 2)
    with pytest.raises(IsADirectoryError):
        store.get_many(["a", "dir"])


def test_store_open_default_ttl(tmp_path):
    for uri in ("redis://localhost/test-open-ttl", f"sqlite:///{tmp_path}/ttl.db"):
        store = get_store(uri, default_ttl=1)
        with store.open("via_open", "wb") as fh:
            fh.write(b"1")
        assert store.exists("via_open")
        time.sleep(1.2)
        assert not store.exists("via_open")


def test_store_ttl_missing_key(tmp_path):
    store = get_store(tmp_path, default_ttl=60)
    with pytest.raises(DoesNotExist):
        store.get("missing")


def test_store_redis_db_prefix():
    # a numeric first path segment selects the redis db, the rest is the prefix
    store = get_store("redis://localhost/1/test-prefix")
    store.put("foo", "bar")
    assert store.get("foo") == "bar"
    # the db selector is not part of the backend key
    assert store._fs.exists("test-prefix/foo")
    assert not store._fs.exists("1/test-prefix/foo")
    assert list(store.iterate_keys()) == ["foo"]
    store.delete("foo")
    assert not store.exists("foo")


def test_store_sql(fixtures_path, tmp_path):
    assert _test_store(fixtures_path, f"sqlite:///{tmp_path}/db.sqlite")


def test_store_memory(fixtures_path):
    assert _test_store(fixtures_path, "memory://")


def test_store_putfs(fixtures_path, putfs_server):
    uri = f"putfs://{putfs_server.split('://', 1)[1]}"
    store = get_store(uri)
    assert isinstance(store._fs, PutFSFileSystem)
    assert isinstance(store._fs, HTTPFileSystem)
    assert _test_store(fixtures_path, uri, literal_percent=False)


def test_store_fs(tmp_path, fixtures_path):
    assert _test_store(fixtures_path, tmp_path)
    # keys map to file names as they are
    assert (tmp_path / "foo bar").is_file()
    assert (tmp_path / "foo%20bar").is_file()
    assert (tmp_path / "100%25").is_file()

    # don't pickle "external" data
    store = Store(uri=fixtures_path)
    content = store.get("lorem.txt", mode="r")
    assert content.startswith("Lorem")

    # put into not yet existing sub paths
    store = Store(uri=tmp_path / "foo")
    store.put("bar/baz", 1)
    assert (tmp_path / "foo/bar/baz").exists()
    assert store.get("bar/baz") == 1

    store = Store(uri=fixtures_path / "sub dir")
    assert len(list(store.iterate_keys())) == 1
    # a literal `%20` is not a space
    store = Store(uri=fixtures_path / "sub%20dir")
    assert len(list(store.iterate_keys())) == 0

    # leading/trailing whitespace in path segments is kept
    (tmp_path / "ws").mkdir()
    (tmp_path / "ws/b").write_text("no space")
    (tmp_path / "ws/b ").mkdir()
    (tmp_path / "ws/b /c").write_text("space")
    assert smart_read(f"{tmp_path}/ws/b /c", mode="r") == "space"
    store = get_store(f"{tmp_path}/ws/b ")
    assert list(store.iterate_keys()) == ["c"]
    store = get_store(tmp_path / "ws")
    assert store.get("b", mode="r") == "no space"
    assert list(store.iterate_keys(prefix="b ")) == ["b /c"]
    store.put("d ", 1)
    store.put(" e", 2)
    assert (tmp_path / "ws/d ").is_file()
    assert (tmp_path / "ws/ e").is_file()
    assert not (tmp_path / "ws/d").exists()
    assert store.get("d ") == 1
    assert store.get(" e") == 2


def test_store_initialize(tmp_path, fixtures_path):
    # initialize (take env vars into account)
    store = get_store()
    assert store.uri == "s3://anystore/another-store"
    assert get_store(uri="foo").uri.endswith("foo")

    store = Store.from_json_uri(fixtures_path / "store.json")
    assert store.uri == "file:///tmp/cache"
    assert store.is_local

    store = Store(uri="s3://anystore", raise_on_nonexist=False)
    assert store.raise_on_nonexist is False

    # store backend fs implementations
    assert isinstance(get_store()._fs, S3FileSystem)  # pytest env var ANYSTORE_URI
    assert isinstance(get_store("memory://")._fs, MemoryFileSystem)
    assert isinstance(get_store("./data")._fs, LocalFileSystem)
    assert isinstance(get_store("./data")._fs, AnyLocalFileSystem)
    assert isinstance(get_store("/data")._fs, AnyLocalFileSystem)
    assert isinstance(get_store("file:///data")._fs, AnyLocalFileSystem)
    assert isinstance(get_store("s3://bucket")._fs, S3FileSystem)
    assert isinstance(get_store("http://example.org/files")._fs, HTTPFileSystem)
    assert isinstance(get_store("redis://localhost")._fs, RedisFileSystem)
    assert isinstance(get_store(f"sqlite:///{tmp_path}/db")._fs, SqlFileSystem)
    # postgresql/mysql resolve to SqlFileSystem but need their drivers installed
    assert fsspec.get_filesystem_class("postgresql") is SqlFileSystem
    assert fsspec.get_filesystem_class("mysql") is SqlFileSystem
    assert isinstance(get_store("putfs://localhost")._fs, PutFSFileSystem)

    # raise missing dependencies
    with pytest.raises(ImportError) as err:
        get_store("gcs://foo")
    assert str(err.value) == "Please install gcsfs to access Google Storage"

    store = StoreModel(uri="memory:///").to_store()
    assert isinstance(store._fs, MemoryFileSystem)


def _test_store_external(fixtures_path, store: Store):
    lorem = smart_read(fixtures_path / "lorem.txt", mode="r")
    keys = [k for k in store.iterate_keys()]
    assert len(keys) == 6
    assert "sub dir/lorem.txt" in keys
    keys = [k for k in store.iterate_keys(prefix="sub dir")]
    assert keys == ["sub dir/lorem.txt"]
    assert store.get("lorem.txt") == lorem
    assert store.get("sub dir/lorem.txt") == lorem
    assert store.info("sub dir/lorem.txt").mimetype == PLAIN

    return True


@pytest.mark.usefixtures("s3_bucket")
def test_store_external(fixtures_path):
    assert _test_store_external(fixtures_path, get_store(fixtures_path))
    assert _test_store_external(fixtures_path, get_store("http://localhost:8000"))

    store = get_store(fixtures_path, serialization_mode="raw")
    target = get_store("s3://anystore", serialization_mode="raw")
    for key in store.iterate_keys():
        target.put(key, store.get(key))
    assert _test_store_external(fixtures_path, get_store("s3://anystore"))
