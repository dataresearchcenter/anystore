# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Development Environment

Use the `.venv` virtualenv for all Python/poetry commands:
```bash
.venv/bin/python -m <module>
.venv/bin/pytest ...
```

## Installing packages

Use the `.venv` virtualenv pip directly instead of `make install` (poetry is not on PATH):
```bash
.venv/bin/pip install -e ".[sql,redis,putfs]"
```

## Common Commands

```bash
# Install dependencies (all extras)
# make install  # requires poetry on PATH; use .venv/bin/pip instead

# Run all tests
make test

# Run a single test file
.venv/bin/pytest tests/test_store.py -v

# Run a specific test
.venv/bin/pytest tests/test_store.py::test_function_name -v

# Linting
make lint

# Type checking
make typecheck

# Pre-commit hooks
make pre-commit

# Build package
make build

# Build + publish docs (zensical, then s3 sync)
make documentation
```

## Behaviour rules for code agents

1. Don’t assume. Don’t hide confusion. Surface tradeoffs.
2. Minimum code that solves the problem. Nothing speculative.
3. Touch only what you must. Clean up only your own mess.
4. Define success criteria. Loop until verified.


## Conventions

- Keep docstrings and docs short, only the essentials; the audience is developers. No reasoning essays. Inline comments only where the code would surprise otherwise. Docstrings carry Args / Returns only for public API documented in `docs/` (rendered via mkdocstrings, see `docs/reference/`); keep their `Example(s):` sections.
- No section banners (`# --- ... ---`, `// --- ... ---`) in code or tests: a comment explains surprising code, it doesn't divide a file.
- Never use em-dashes (`—`) in prose (docstrings, comments, docs, commit messages, PR text). Use a normal hyphen (`-`) or restructure the sentence.
- In `docs/` markdown prose, keep each paragraph on a single line (do not hard-wrap; one line per paragraph, separated by blank lines). Code docstrings and comments wrap normally.
- Import at module top level. Use a function-local (inline) import only to break a genuine circular dependency; a type-only import belongs under `if TYPE_CHECKING:` instead.


## Architecture

**anystore** is a unified key-value storage interface supporting multiple backends (local filesystem, S3, Redis, SQL, HTTP, memory) via fsspec.

### Layer Hierarchy (strict top-down imports)

```
Layer 0:  types, exceptions
Layer 1:  settings
Layer 2:  logging
Layer 3:  logic/        — pure business logic (constants, serialize, uri, io, virtual, compress)
Layer 4:  util/         — checksum, data helpers, misc
Layer 5:  model/        — pydantic models (StoreModel, Info, Stats, BaseModel)
Layer 6:  fs/           — custom fsspec filesystem implementations
Layer 7:  store/        — Store, Keys, UriResource, virtual store
Layer 8:  io/           — smart_read/write/stream, Writer, SmartHandler
Layer 9:  decorators.py — @anycache, @error_handler
Layer 10: interface/    — Queue, Tags, Lock, RateLimit, Loader
Layer 11: cli.py, __init__.py
```

Each layer may only import from layers above it (lower number). Lazy imports
are used sparingly for circular breaks at layer boundaries (e.g.
`model/base.py` lazily imports `io.smart_read`), as are `TYPE_CHECKING`-only
imports (e.g. `logic/io.py` type-hints `Store`).

### Package Layout

- **`logic/`** — Pure business logic, no store/fs dependencies
  - `compress.py` — `CompressKind`, `open_codec` (codecs layered inside `Store.open`)
  - `constants.py` — `CHUNK_SIZE` (from `shutil.COPY_BUFSIZE`), `DEFAULT_MODE`, scheme constants
  - `io.py` — `stream`, `stream_bytes`, `iter_lines` (low-level I/O primitives)
  - `serialize.py` — Serialization modes (`auto`, `json`, `pickle`, `raw`)
  - `uri.py` — URI parsing, validation, `UriHandler`
  - `virtual.py` — `VirtualIO` wrapper class
- **`util/`** — Utility functions (re-exports all public names from submodules and `logic/uri` via `__init__.py`)
  - `checksum.py` — `make_checksum`, `make_data_checksum`, `make_signature_key`, `make_uri_key`
  - `data.py` — `clean_dict`, `dict_merge`, `model_dump`, `pydantic_merge`, json/yaml dumpers
  - `misc.py` — `rm_rf`, `mask_uri`, `ensure_uuid`, `get_extension`, `guess_mimetype`, `format_bytes`, `Took`
- **`model/`** — Pydantic models
  - `base.py` — `BaseModel` plus json/yaml/remote mixins
  - `store.py` — `StoreModel` (store configuration)
  - `info.py` — `Info` (normalized `fs.info()`) and `Stats`
- **`fs/`** — Custom fsspec filesystem implementations
  - `local.py` — `AnyLocalFileSystem` (overrides `file://`/`local://` with fast `exists` and lazy `iter_find`)
  - `redis.py` — `RedisFileSystem` (falls back to fakeredis when `REDIS_DEBUG` is set)
  - `sql.py` — `SqlFileSystem` (SQLite, PostgreSQL, MySQL)
- **`store/`** — Main store interface
  - `base.py` — `Store` class (main entry point, extends `StoreModel`)
  - `__init__.py` — `get_store(uri)` factory with a process-wide store cache
  - `keys.py` — `Keys`: relative/absolute key conversion per backend
  - `resource.py` — `UriResource`, key-bound facade over `Store`
  - `virtual.py` — `get_virtual_store()`, temporary store for downloads
- **`io/`** — User-facing I/O (package with submodules)
  - `handler.py` — `SmartHandler`, `smart_open`
  - `read.py` — `smart_read`, `smart_stream`, `smart_stream_csv/json`, model variants, `open_virtual`
  - `write.py` — `smart_write`, `Writer`, `ModelWriter`, csv/json variants
  - `logging.py` — `logged_items` (structlog progress logging, or a `SyncProgressBar` when `total` is known)
  - `progress.py` — `SyncProgressBar`/`ProgressTask`/`Throughput` (rich multi-task
    progress display with byte throughput, plus `logging_through` which routes log
    output through the same console so bars and log lines don't garble each other)
- **`decorators.py`** — `@anycache`, `@async_anycache`, `@error_handler`, `@async_error_handler`
- **`interface/`** — Higher-level abstractions: `Queue`/`Queues`, `Tags`, `Lock`, `RateLimit`, `Loader` (typed read-through cache with a per-request layer, `LoaderScope` ASGI middleware), plus cached
  `get_tags` / `get_lock` / `get_queue` / `get_rate_limit` factories in `__init__.py`
- **`cli.py`** — Typer CLI (`anystore` command)

### Store Pattern

1. `get_store(uri)` dispatches to the appropriate backend based on URI scheme
2. `Store._fs` lazily initializes the fsspec filesystem via `fsspec.url_to_fs()` (a `cached_property`, as is `Store._keys`)
3. `store/keys.py` handles conversion between relative user keys and absolute backend keys (each backend has different key prefix semantics)
4. `get_store()` caches stores in a process-wide dict guarded by a lock, keyed by a checksum of `(uri, kwargs)`; the backend fs is instantiated eagerly once so a missing optional dependency raises `ImportError` at store creation
5. Serialization modes (`auto`, `json`, `pickle`, `raw`) are handled in `logic/serialize.py`

### Import Rules

- `logic/` and `util/` are leaf layers — they must not import from `model/`, `fs/`, `store/`, `io/`, or higher
- `util/__init__.py` re-exports all public names from submodules and `logic/uri` (e.g. `from anystore.util import clean_dict`)
- `io/__init__.py` re-exports the public API for convenience (`from anystore.io import smart_read`)
- Lazy imports are only acceptable to break circular dependencies at layer boundaries

### putfs

anystore has no HTTP blob server of its own. The `putfs://` scheme is provided by the external [putfs](https://putf.sh) package (extra: `putfs`), which registers its own `PutFSFileSystem` fsspec entry point and needs nothing from anystore beyond the generic `HTTPFileSystem` branch in `store/keys.py`. Its server ignores `Range` (nginx serves reads in production), so ranged reads only work behind nginx.

### Entry Points

- **CLI**: `anystore` command via `anystore.cli:cli`
- **Python**: `from anystore import get_store, anycache, smart_read, smart_write`
- **Config**: Environment variables with `ANYSTORE_` prefix (base settings like `DEBUG`, `REDIS_DEBUG`, `LOG_LEVEL` are unprefixed)
- **fsspec**: Custom schemes registered via entry points in `pyproject.toml` — `file`/`local` (overriding fsspec's own `LocalFileSystem`), `sql`/`sqlite`/`mysql`/`postgresql`, `redis`

### Testing Notes

- `pyproject.toml`'s `[tool.pytest_env]` sets `REDIS_DEBUG=1`, so redis tests run against **fakeredis** — no local Redis server needed despite the `redis://localhost` URIs
- `conftest.py` autouse fixtures spawn a `http.server` on port **8000** (serving `tests/fixtures`) and a moto S3 server on port **8888**; both ports must be free
- S3 tests use `moto` for AWS mocking
- `tests/fs_shared.py` holds the shared filesystem test suite, imported by each `test_fs_*.py` with backend-specific `fs`/`key` fixtures
- `tests/conftest.py`'s `putfs_server` fixture spawns a real `granian putfs.api:app` subprocess on a free port; `putfs.api` binds `PUTFS_ROOT` at import time, so it cannot run in-process
- Backends that cannot serve HTTP range requests (putfs) override the `supports_ranges` fixture to `False`, which skips the ranged tests in `fs_shared.py`
- `test_store.py::_test_store()` is a shared roundtrip test exercised against every backend
- `test_store_sql` child store prefix test is a known limitation (SQL URIs are ambiguous about file path vs key prefix)
