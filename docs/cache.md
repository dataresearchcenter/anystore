`anystore` can be used as a simple cache backend and provides some useful helpers for caching parts of an application. For performance reasons, the storage backend should be a `redis` instance or a `sql database`, but of course any other (e.g. file-like) backend could be configured.

All high level functions described in the [basic usage](./usage.md) of course work here as well.

## Set up

Assuming a `redis` server is running at localhost, `anystore` could be configured via environment vars (see [configuration](./configuration.md)) or store initialization at runtime.

```bash
export ANYSTORE_URI=redis://localhost

# takes any valid redis connection uri string:
export ANYSTORE_URI=redis://user:password@host:port
```

A useful example configuration for a 1 hour redis cache (assuming all data is json serializable) could look like this:

```python
from anystore import get_store

store = get_store(
    uri="redis://localhost/my-cache-001",
    serialization_mode="json",
    raise_on_nonexist=False,  # just return `None` for missing data
    default_ttl=3600,
)
```

All these options could be configured with these environment variables:

```bash
ANYSTORE_URI=redis://localhost/my-cache-001
ANYSTORE_SERIALIZATION_MODE=json
ANYSTORE_RAISE_ON_NONEXIST=0
ANYSTORE_DEFAULT_TTL=3600
```

## Use the cache

Simply set up the store and store and retrieve data from it:

```python
from anystore import get_store

# if configured via env var
store = get_store()
# or configure during runtime
store = get_store("redis://localhost")

# store data valid for 1 hour
store.put("cache_key", data, ttl=3600)

# retrieve and remove from cache
res = store.pop("cache_key")

```

### `anycache` decorator

Decorate a function with it to retrieve the cached result on next call. By default, the cache key is computed from the input arguments (see below for configuration).

```python
from anystore import anycache

@anycache()
def calculate(data, ttl=3600):
    # a very time consuming task
    return result

# 1. time: slow
res = calculate(100)

# 2. time: fast, as now cached
res = calculate(100)

```

### decorator options

Most notably the `store` to use for the decorator and a `key_func` to compute the cache key based on the input.

```python
from anystore import get_store, anycache

store = get_store("s3://slow-cache")

# transform the input `name` to uppercase for the cache key
@anycache(store=store, key_func: lambda x: x.upper())
def get_result(name):
    # do something
    return result

```

For all the parameters, [see reference](./reference/decorators.md)

## Example

[`@anycache` is used for api view cache in `ftmq-api`](https://github.com/dataresearchcenter/ftmstore-fastapi/blob/main/ftmstore_fastapi/views.py)

```python
from anystore import get_store, anycache

cache = get_store("redis://localhost")

@anycache(store=cache, key_func=lambda q: f"api/list/{q.make_key()}", ttl=60)
def get_list_view(q: Query) -> Response:
    result = ... # complex computing will be cached
    return result
```

## Typed loader

`Loader` is a read-through cache for objects that live in an upstream backend (a database, a search index, an api). Register a fetch function per type, then look objects up by id. A lookup checks a per-request dict, then the store, then calls the fetch function, and stores what it fetched. Upstream misses are only remembered for the current request.

```python
from anystore import get_store
from anystore.interface import Loader, LoaderScope

loader = Loader(get_store("redis://localhost/0/my-app/loader"))


@loader.register(User, fetch_many=fetch_users, ttl=3600)
def fetch_user(user_id: str) -> User | None:
    return db.get_user(user_id)


user = loader.get(User, "1")
users = loader.get_many(User, ["1", "2"])  # {"1": User, "2": User}, missing ids omitted
loader.invalidate(User, "1")  # after a write
```

`fetch_many` returns the found objects keyed by the requested id; without it, `get_many` calls the fetch function per id. Reads of several keys go through `Store.get_many`, a single `MGET` on redis. Pydantic models are stored as json, other types need `serialize` / `deserialize` functions. A per-type `ttl` needs a backend with per-key ttl (redis, sql); on other backends set `default_ttl` on the store.

The per-request layer is only active inside `loader.scope()`. For ASGI apps (FastAPI, Starlette) add the middleware, so repeated lookups within one request don't hit the store again:

```python
app.add_middleware(LoaderScope, loader=loader)
```

`loader.get_etag(User, "1")` returns an opaque etag of the object's content (or of a seed registered with `@loader.register_etag(User)`), to use as an http `ETag` header.

For all the parameters, [see reference](./reference/loader.md)
