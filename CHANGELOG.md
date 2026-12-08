## v1.7.1 (2026-12-08)

### Fix

- changelog typos
- **io**: seekable probing codecs over http stream
- **commitizen**: add annotated tag

## v1.7.0 (2026-12-07)

### Feat

- **ci**: switch to commitizen, release workflow

## v1.6.1 (2026-12-04)

### Feat

- **sentry**: pass through app version

## v1.6.0 (2026-12-03)

### Feat

- implement (refactored) resolver cache from aleph
- **sentry**: bump sentry sdk requirement
- **logging**: report errors to sentry, fix error handlers

### Fix

- **logging**: add stdlib log extras for sentry

## v1.5.8 (2026-11-24)

### Fix

- **github/ci**: actually run pre-commit
- **docs**: apply new domains / branding

## v1.5.7 (2026-11-04)

### Feat

- **io**: use SyncProgressBar for logged_items

## v1.5.6 (2026-10-29)

## v1.5.5 (2026-10-15)

### Fix

- **tests**: adapt to latest moto

## v1.5.4 (2026-10-10)

### Fix

- **logic/io**: iter seekable lines lazy

## v1.5.3 (2026-10-08)

## v1.5.2 (2026-10-02)

### Feat

- **deps**: putfs 0.6.0

### Fix

- **logic/uri**: ... in paths are safe except /../

## v1.5.1 (2026-10-01)

### Feat

- **io**: stream_iter

### Fix

- **uris**: don't strip whitespace

## v1.5.0 (2026-09-29)

### Feat

- don't decode uris

## v1.4.2 (2026-09-24)

### Fix

- **tests**: avoid ttl leakage in shared stores

## v1.4.1 (2026-09-11)

### Feat

- **io**: add ProgressBar
- **make**: publish documentation

### Fix

- **docs**: add progress bar reference
- **io/write**: ensure write csv header

## v1.4.0 (2026-09-08)

### Feat

- add more compressions
- add compression to io handler

### Fix

- typing
- **logic/uri**: join_uri with Uri arguments

## v1.3.1 (2026-09-01)

## v1.3.0 (2026-08-31)

### Feat

- replace api with putfs, QUERY listing
- **io/stream**: return byte count

## v1.2.7 (2026-08-24)

### Fix

- **store**: make ensure parents private
- **logic**: rely on system chunk size

## v1.2.6 (2026-08-06)

### Feat

- allow path traversal opt-in

### Fix

- **decorator**: avoid setting invalid attr
- **redis**: drop redis_prefix and fix db uri

## v1.2.5 (2026-07-15)

### Feat

- **types**: add missing annotations

### Fix

- **logging**: resolve sys.stderr lazily

## v1.2.4 (2026-07-03)

### Fix

- sort out fsspec deps split

## v1.2.3 (2026-07-01)

### Fix

- **tags**: enforce utc

## v1.2.1 (2026-06-09)

## v1.2.0 (2026-05-17)

## v1.1.9 (2026-05-12)

### Fix

- **fs/api**: Sign properlier

### Refactor

- **fs/api**: Refactor pre-sign url params

## v1.1.8 (2026-05-05)

### Refactor

- mkdocs -> zensical

## v1.1.7 (2026-04-21)

### Fix

- Fix serialization

### Perf

- **serialization**: Skip pydantic revalidation

## v1.1.6 (2026-04-07)

### Fix

- **fs/api**: Properly handle client kwargs

### Refactor

- **store/api**: Relative listing endpoint, trailing slash

## v1.1.5 (2026-03-23)

### Perf

- **fs**: Fast path for .exists()

## v1.1.4 (2026-03-10)

## v1.1.3 (2026-03-02)

### Perf

- **fs/sql,redis**: Don't use original fs parent ls for info()

## v1.1.2 (2026-02-26)

### Fix

- **fs**: Fix custom fs url pass through

## v1.1.1 (2026-02-26)

### Fix

- **fs/redis**: Don't fail for non-string datatype

## v1.1.0 (2026-02-18)

### BREAKING CHANGE

- sha1 -> sha256

### Feat

- **util**: Add fast hash (imohash)

### Fix

- **util**: dict_merge distinct listish
- **util**: Type fix mask_uri

### Refactor

- **api**: Use GET method for keys listing
- **api**: Use GET method for keys listing

### Perf

- **fs/local**: Use lazy os.walk for iterate_keys

## v1.0.1 (2026-02-02)

## v1.0.0 (2026-02-02)

### Feat

- Inline servicelayer RateLimit
- **util**: Re-export logic/uri
- **store**: Main exports
- Introduce api for going full circle
- **interfaces**: Export interface factories
- **core**: Add UriResource
- **fsspec**: Create proper FileSystems for sql, redis

### Fix

- **interface/ratelimit**: Make sure not raise on nonexist
- **fs**: Make sql/redis truly optional
- **store**: Properly raise non exist for open()
- **logic/io**: Don't strip lines in iter_lines
- **util**: Add non-local guard to rm_rf
- **io**: Stream lines for unseekable streams
- **tests/serialize**: Fix module import
- **store/virtual**: Fix uri handling
- **mirror**: Fix non-existing parents
- **model**: Make mimetype a stable property on Stats
- **store**: Properly delete with key_prefix

### Refactor

- Reorganize codebase layering
- Refactor (simplify?) virtual io
- Re-organize util module, streamline streams
- **tests**: Reorganize shared fs tests
- **io**: Move partly to logic, use UriResource
- Refactor Store implementation

### Perf

- **cli/io**: Stream better
- **store/init**: Cache get_store again
- Stream bytes properly
- **cli/io**: Stream better

## v0.4.3 (2026-01-19)

### BREAKING CHANGE

- **util/make_data_checksum**: Use banal.bytes_iter

### Feat

- Introduce FIFO Queue for file-like backends
- **BaseModel**: Add generic to_dict method

### Fix

- **queue**: Fix inheritance test

## v0.4.2 (2025-12-19)

### Fix

- **serialize**: Fix None values in return

## v0.4.1 (2025-12-17)

### Fix

- **io**: Make orjson dump more stable

## v0.3.11 (2025-09-01)

## v0.3.10 (2025-08-17)

### Feat

- Add weakref_cache decorator similar to functools.cache
- **util**: Took time contextmanager
- **util**: Add mask_uri helper

## v0.3.9 (2025-07-28)

### Perf

- **store/redis**: Use connection pooling

## v0.3.8 (2025-07-16)

### Feat

- Add global lock mechanism
- **util**: uuid7
- Add simple tags store
- **io**: Add yaml dumplings
- **store**: Add ensure_parent method

### Fix

- **io**: Encode correctly for httpx stream
- **tags**: Only set tag after success
- **io**: Use correct file handler for fsspec open file

### Perf

- **io**: Use httpx streaming when applicable
- **worker**: Provide non-threaded sync alternative

## v0.3.7 (2025-06-18)

### Feat

- **store**: Add key_prefix for stores
- **util**: make_uri_key

## v0.3.6 (2025-06-11)

### Feat

- **store/fs**: Implement ttl based on file last_updated
- **util**: Dump json models
- **settings**: BaseSettings for subclassing in other apps
- **model**: Ensure updated_at for BaseStats
- **io**: Add single smart_write_model and tweaks
- **decorators**: Add retries and backoff to error_handler
- **virtual**: Compute checksum for virtual tmp files
- **util**: Add uri_to_path helper
- **model**: Create Store from StoreModel

### Fix

- **io**: Pass through kwargs for csv mode correctly

## v0.3.5 (2025-05-27)

### BREAKING CHANGE

- Drop workers

### Feat

- **model**: Add mimetype to stats model
- **util**: Add pydantic merge
- **io**: Add more helpers
- **util**: Add guess mimetype by file ext

## v0.3.4 (2025-05-12)

### Feat

- Add @error_handler decorator

## v0.3.3 (2025-05-05)

### Fix

- Tweak io and serialization

## v0.3.2 (2025-05-04)

## v0.3.1 (2025-04-30)

### Feat

- **io**: More magic

### Fix

- **store**: omg

## v0.3.0 (2025-01-16)

### BREAKING CHANGE

- Don't cache get_store
- **util**: Change checksum logic for str/byte values

### Feat

- **util**: model_dump for pydantic objects
- **io**: smart_write_json
- **io**: smart_stream_json
- Disable caching globally via settings (env)
- **cli**: Iterate keys with info metadata

### Fix

- **utils**: Make path_from_uri work for every uri
- **store**: Stabelize dict iteration
- **store**: Pass through backend config correctly

### Perf

- **util**: Generate checksums a lot faster

## v0.2.2 (2025-01-03)

### Feat

- **store**: Configure if to store None values
- **worker**: Add writer

### Fix

- **store**: Make sql store connections thread safe
- **io**: Fix AnyIO handling for uri
- **io**: Properly handle TextIO for uri

## v0.2.1 (2024-12-20)

### Feat

- **util**: name_from_uri
- **worker**: Add queue_task method to be called during runtime

### Fix

- **store**: Pass through open mode for streaming
- **worker**: Fix heartbeat and stop handling

### Refactor

- Simplify virtual

### Perf

- **tests**: Avoid deadlocks in mirror test
- **worker**: Don't block heartbeat too long (reverts #7447e4d)

## v0.2.0 (2024-12-02)

## v0.1.13 (2024-11-06)

### Fix

- stuff
- **store**: Ensure unquoted uris

## v0.1.12 (2024-11-03)

### BREAKING CHANGE

- **util**: Change default hashing algorithm to SHA1

### Feat

- **worker**: Heartbeat and status model
- **store**: Simple store mirroring
- **store**: Glob keys
- **worker**: configure threads via settings
- **store**: Make all implementations IO-able
- **virtual**: Add open_virtual contextmanager
- Add simple local threading worker
- **store**: get_store_for_uri helper
- **store**: ZipStore
- **store**: stream_bytes
- **store**: Add info stats
- **store**: Add div operator for prefixing
- **util**: Add join_uri helper
- **store/virtual**: Add cleanup
- **store**: Add public delete function
- **store**: get checksum for key
- VirtualStore

### Fix

- **decorator**: Fix model serialization
- **store/redis**: Import fakeredis only in debug mode
- **store**: Mirror: Pass through additional kwargs
- **store**: Unquote keys
- **store/zip**: Fix pass through compression option
- **store/memory**: Fix initialization
- **util**: Tweak join_uri
- **decorator**: Correct serialization func override
- **store**: Use DEFAULT_HASH_ALGORITHM
- **virtual**: Initialize with optional prefix
- erf
- **store/sql**: Don't cache sqlalchemy Metadata
- **store**: Tweak optional prefix

### Refactor

- **store**: Move validation to StoreModel
- **store**: Move model to separate file

### Perf

- **cli**: stream store keys
- **worker**: Don't block producing thread before consuming

## v0.1.11 (2024-09-07)

### Feat

- MemoryStore

## v0.1.10 (2024-09-06)

### Feat

- **decorator**: Apply correct store serializers
- **serialize**: pass explicit functions

## v0.1.9 (2024-08-20)

### Feat

- **store**: Add optional ttl for redis and sql
- **store**: Add pop command

## v0.1.8 (2024-07-26)

### Perf

- **decorators**: Add @async_anycache

## v0.1.7 (2024-07-24)

### Feat

- **store**: Test if key exists

### Fix

- **decorator**: Allow no args

## v0.1.6 (2024-07-11)

### Feat

- **serialization**: Handle pydantic models properly

### Fix

- **store/redis**: Handle fakeredis import better

## v0.1.5 (2024-06-18)

### Fix

- **io**: Ensure bytes for stdout
- **mixins**: Fix overwrite of extra data

## v0.1.4 (2024-06-04)

## v0.1.3 (2024-05-08)

### Fix

- **store**: init with default path

## v0.1.2 (2024-04-03)

### Feat

- **store**: add stream method for file-like store

### Fix

- **decorator**: ensure non None keys

## v0.1.1 (2024-03-14)

## v0.1.0 (2024-03-06)

### Feat

- **cli**: Add key iteration command
- **store**: Iterate keys
- **store**: SqlStore
- **store**: RedisStore
- **store**: Prepare adding more store backends

### Fix

- **decorator**: Only store things if key is a key
- **util**: clean_dict: keep False values

## v0.0.6 (2024-02-24)

## v0.0.5 (2024-02-23)

### Feat

- **decorator**: add custom serialize func

## v0.0.4 (2024-02-08)

### Fix

- **io**: make bytes buffer not fail in weird circumstances

## v0.0.3 (2024-02-02)

### BREAKING CHANGE

- set -> put

### Feat

- cli
- decorator
- **store**: initialize via settings
- store
- serialization
- (mixins)
- **util**: ensure_uri, clean_dict
- **io**: smart open
