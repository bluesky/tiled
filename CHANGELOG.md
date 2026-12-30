<!-- Add the recent changes in the code under the relevant category.
Write the date in place of the "Unreleased" in the case a new version is released. -->

# Changelog

## Unreleased

### Added

- EXPERIMENTAL: an asynchronous Python client, `tiled.client.aio`, for use
  inside asyncio applications. Async counterparts of the client classes,
  built on the same protocol layer as the synchronous client.
- `tiled.queries.queries_to_params`, which encodes queries as the
  `filter[...]` query parameters of the HTTP API.

### Changed

- Internal: the Python client's protocol knowledge -- request building,
  response parsing, and retry policies -- now lives in pure, I/O-free modules
  under `tiled.client._protocol`, with the client classes reduced to thin
  shells. Groundwork for an async client (#116).
- The URL length above which the Python client sends a POST instead of a GET
  is `tiled.client._protocol.request.RequestDraft.URL_CHARACTER_LIMIT`.
  `BaseClient.URL_CHARACTER_LIMIT` is removed; setting it has no effect.
- `tiled.client.xarray.LENGTH_LIMIT_FOR_WIDE_TABLE_OPTIMIZATION` moved to
  `tiled.client._protocol.dataset`, and
  `tiled.client.container.LENGTH_CACHE_TTL` moved to `tiled.client.base`.
  Setting the old names has no effect.
- `tiled.client.utils.export_util` takes the client's `Context` as its third
  argument, in place of a `get` callable, and accepts `repeated_param`.
- `DataFrameClient.new_variation` takes the same arguments as the other
  clients' `new_variation`: `structure_clients`, `include_data_sources`,
  `structure`. `structure` was its first positional argument.
- `ArrayClient.write_block` and `SparseClient.write_block` raise `ValueError`
  when the block index does not have one entry per dimension.
  (`SparseClient.write_block` ignored surplus entries.)
- The server's array-patch conflict message is now phrased in
  interface-neutral terms ("Set extend=true ...") and the Python client
  surfaces it as-is, instead of rewriting URL-query phrasing into Python
  keyword phrasing. Against servers older than this release, the client
  now shows the server's original ("Use ?extend=true ...") message.
- `keys()`, `values()` and `items()` of a container reject a `page_size`
  below 1 with a `ValueError`. A page size of 0 used to send requests without
  end.
- `len()` of a container asks the server for the count, also right after
  entries were listed. The count that comes with a page of entries may be a
  lower bound, so it is used only for the approximate count in the `repr`.
- The server gives no `next` link for a page requested with `page[limit]=0`.
  The link used to point at the same empty page.

### Removed

- `ArrayClient.fetch_count` and `DaskArrayClient.fetch_count`, which existed
  to compute progress-bar totals. Totals are now derived from the chunking of
  the lazy (dask) read, which is one chunk per HTTP request.
- `write_partition` and `append_partition` no longer accept the data before
  the partition index. That order has raised a `DeprecationWarning` since
  v0.1.0; it now raises a `TypeError` that names the order to use,
  `(partition, dataframe)`. The `TiledWriter` that bluesky 1.15.1 and
  earlier ship in `bluesky.callbacks.tiled_writer` uses the old order;
  bluesky 1.16.0 and `bluesky-tiled-plugins` use the current one.

### Fixed

- The xarray wide-table fetch (reading a dataset of many scalar/short
  variables in one request) now retries on transient failures like all other
  read paths.
- The guard that lets a retried create adopt a node made by its own earlier
  attempt now compares specs in order. Spec order is significant, so a node
  with the same specs in a different order is a genuine conflict (409).
- `write_array` now builds its structure with `ArrayStructure.from_array`,
  the canonical constructor, so an array with a structured (record) dtype is
  described field by field and can be written. It was described as an opaque
  void type, which the write rejected.
- `Container.export` with a long `fields` selection, and the `export` of a
  table with a long `columns` selection, now switch to an equivalent POST
  when the URL would exceed the client's URL length limit, as table reads
  already did, instead of sending an over-long URL.
- The length of a GET URL is estimated with its values percent-encoded and
  its other parameters counted, so a selection of non-ASCII column names
  switches to POST when it should.
- The endpoints that the Python client derives from a node's link (metadata
  revisions, `distinct`, asset manifests and bytes, registration, stream
  close) are derived from the path only. For a server whose host name or
  base path starts with `metadata`, the client sent these requests to
  another address.
- A sorting key that carries the HTTP API's own prefix (`"-color"` or
  `"+color"`) is combined correctly with its direction. A descending
  direction, as in `c.sort(("-color", -1))`, failed with a 422.
- Looking up a key in a container filtered by `KeyLookup` returned the
  filtered node whatever key was asked for. It now raises `KeyError` for a
  key that is not in the search results.
- `SparseClient.read_block` returns an array with the shape of the block. It
  returned the shape of the whole array around the block's values. A block
  index that the array does not have raises `IndexError`, as in
  `ArrayClient.read_block`.
- `CompositeClient.read` works when a selected variable is a scalar.
- `append_partition` rejects a partition index that is out of range. The
  index one past the last partition, and negative indexes, were accepted.
  `write_partition` and `append_partition` accept any integer as the index,
  such as a numpy integer.
- `update_metadata` and `patch_metadata` accept `Spec` instances in a specs
  patch and keep the local `specs` readable. `patch_metadata` leaves the
  caller's patch unmodified.
- After a `patch_metadata` that changes only the specs, the local metadata
  reflects what a spec's validator made of it.
- `RaggedClient.write_block` accepts a list of lists, as `write` does.
- `from_context` with `node_path_parts`, `from_uri` with the URI of a node,
  and `parent` work for a node whose path holds characters that have a
  meaning in a URL, such as `#` or `?`.
- A listing of keys in a non-default sort order was cut short when the
  container holds more entries than `exact_count_limit` (100 by default):
  `list(c.sort(("color", 1)))` returned 200 keys at most, and
  `delete_contents()` on a sorted container left entries behind. The server
  built the `next` link from a count that is only a lower bound for such
  containers. It reads one entry past the page instead.
- `len()` of a container with more than `exact_count_limit` entries returned
  101 for one second after its keys were listed or its `repr` was shown.
  `len()` of search results returned 0 or 1 for one second after a key was
  looked up in them, and the number of deleted entries after
  `delete_contents()` without keys.
- `len()` of search results on a node whose contents come in-line (an xarray
  dataset) counted all the contents, not the results.
- An empty slice of `keys()`, `values()` or `items()`, such as `[0:0]`,
  `head(0)` or `tail(0)`, sent requests without end. It returns an empty list
  and sends none.
- `sort()` accepts `ASCENDING` and `DESCENDING`, as documented. It raised a
  `TypeError`.
- `ArrayClient.compute()` returns the array. It raised an error.
- Two slices of one array, read through the dask client and computed
  together (`dask.compute(a[:5], a[5:])`), both returned the data of one of
  them when each slice is large enough to be fetched in several requests.
- `CompositeClient.read(variables=[])` returned every table column instead
  of an empty dataset. A table none of whose columns is requested is not
  downloaded, and each array is looked up once, not twice.
- An API key given in the query of a plain-HTTP URI (`?api_key=...`) is not
  sent with the request that checks whether the server offers HTTPS.
- Requests that overlap on an in-memory SQLite catalog (or authentication
  database) each run in a transaction of their own. They used to share one
  connection, so a commit or rollback of one request applied to the
  half-finished work of the others: concurrent creates failed, lost nodes, or
  answered with another request's node.

### Maintenance

- The tests restore the "tiled" loggers after each test. A test that starts
  a server with Tiled's logging configuration no longer hides log records
  from the `caplog` of the tests that run after it on the same worker.

## v0.2.25 (2026-12-21)

### Changed

- The soft links in an HDF5 group are told by its adapter, with the new method
  `HDF5Adapter.soft_links`, which the export to HDF5 uses to write them as
  links. `HDF5ArrayAdapter` no longer takes the `soft_link` argument or has
  the `soft_link` attribute, both added in v0.2.22: a link is an entry of the
  group that holds it, not a property of the array that it points to.
- An array that spans several HDF5 files is read without opening every one of
  them, if its data source has the `chunks` property (the chunks of the array
  as it is stored in the files) and either each file holds a single chunk
  along the first axis, or the `extents` property gives the length of the
  array in each file. Only the files that hold the requested data are then
  opened, and only their assets are loaded from the catalog. Otherwise the
  files are all opened for every read, as before.
- The assets of a data source are registered together when a node is created
  or its data source is updated: a constant number of statements for every 500
  assets, instead of three statements and a check of the file system for each asset.

### Added

- The Python client sends the trace context of the application (the
  `traceparent` header) with its requests when the application records an
  OpenTelemetry trace, so a server with tracing enabled adds its spans to the
  trace of the application instead of starting one per request.

### Fixed

- The Zarr routes serve the blocks of an array that is stored by Tiled itself
  (written through the client, as Zarr). Every such request failed with a 500.
- The server handles each request in a fresh context (uvicorn's
  `reset_contextvars`, requiring uvicorn 0.45 or later). Previously, on a
  keep-alive connection, a request could inherit the context of the previous
  request, so that its trace was recorded as part of the previous one.

### Security

- The GraphQL list queries `entities` and `links`, and the `outgoingLinks` and
  `incomingLinks` of an entity, returned graph records to requests without the
  `read:metadata` scope, including requests with no credentials at all to a
  server that requires them. Without an access policy every record was
  returned; with one, the records that the policy's tags allow. Affects
  0.2.15 through 0.2.24. Reported by Zackary Loevseth.
- The GraphQL mutations of existing records check the `write:metadata` scope
  before looking up the record, so they no longer reveal whether it exists.
  They also require `read:metadata`: as in the REST API, a record that the
  requester may not read does not exist for them, so `updateEntity` and
  `updateLink` return null and `deleteEntity` and `deleteLink` return false
  (previously an error or, for a credential with `write:metadata` only, the
  updated record), and `createLink` reports such an entity as not found.
- Binding an entity to a catalog node (`nodePathParts` in `createEntity` and
  `updateEntity`) requires `write:metadata` on that node, and a node that the
  requester may not read is reported as not found. Previously any credential
  with the `write:metadata` scope could attach entities to any node, where
  everyone who can read the node sees them, and could tell from the error
  whether a catalog path exists.
- The GraphQL list queries reject a `limit` that is negative (which meant no
  limit on SQLite) or greater than 1000, and a negative `offset`.
- The Zarr routes (`/zarr/v2` and `/zarr/v3`) refuse a block that starts beyond
  the end of the array, with a 400. Such a block was padded with zeros to
  the size of a block counted from the start of the array, so that a single
  request with a large block index, from anyone who may read the array, made
  the server allocate memory in proportion to that index.
- The check of webhook URLs also refuses addresses that reach an IPv4 host
  through NAT64 (`64:ff9b::/96` and `64:ff9b:1::/48`) when that host is
  refused, multicast addresses, and the reserved IPv4 ranges `192.0.0.0/24`,
  `198.18.0.0/15` and `240.0.0.0/4`.

### Maintenance

- Run the CI and documentation workflows on the `merge_group` event, so pull
  requests can be merged through GitHub's merge queue.
- CI runs pytest with one xdist worker per logical CPU instead of per
  physical core, and the documentation build runs once per pull request
  and cancels superseded runs.
- Add a `.github/CODEOWNERS` file so that reviewers are requested
  automatically for the parts of the codebase they maintain.

## v0.2.24 (2026-12-12)

### Security

- Replace the `orjson` dependency with `meteorjson`, the Trail of Bits fork
  with the same API. All orjson releases through 3.13.0 have unpatched
  critical vulnerabilities (CVE-2026-111182 and others, disclosed 2026-12-10)
  that allow key-cache poisoning on `loads()` and heap corruption on
  `dumps()`, with no fix from the orjson maintainer. Trail of Bits has
  committed to security fixes for the fork through 2027-05-31; plan a
  longer-term replacement before then.

## v0.2.23 (2026-11-25)

### Security

- The WebSocket route `/stream/single` requires the `read:data` and
  `read:metadata` scopes, like the HTTP routes that serve the same data. A
  credential without them was accepted
  _when the server had no access policy configured_.
- The webhook URL check also refuses IPv6 addresses that stand for a blocked
  IPv4 address (IPv4-mapped, IPv4-compatible, 6to4 and Teredo), and the
  unspecified address `::`.

### Added

- A migration script can declare `required_at_startup = False`, meaning that
  the server does not need this migration in order to work. The server then
  starts, with a warning, on a database that has not applied it yet (but is
  at the previous revision), so that a new version of Tiled can be deployed
  before the database is upgraded. A database two or more migrations behind
  is refused, as before. The catalog migration in this release declares this.
- `streaming_cache.key_prefix`, prepended to every Redis key and pub/sub
  channel the streaming cache uses. These are named by node ID alone, so
  separate Tiled deployments sharing one Redis server received each other's
  streamed data; giving each deployment its own prefix keeps them apart. Tests
  that use Redis each get a unique prefix, which fixes intermittent failures
  when they ran at the same time on different pytest-xdist workers.

### Fixed

- The OAuth authorization redirect no longer requests the `offline_access`
  scope by default. Identity providers that reject it, such as ORCID, failed
  every login. The redirect now requests `openid`, plus `extra_scopes` for
  `EntraAuthenticator`, which can list `offline_access` to request it again.
  [#1658](https://github.com/bluesky/tiled/issues/1658)
- Node keys are percent-encoded wherever they become a segment of a URL path,
  in the links the server returns and in the URLs the Python client builds.
  A key with `#`, `?`, a space or `+` addressed another node or failed: writing
  `run#1` wrote to `run`.
- `ArrayClient.write` and `write_block` check the data against the array's
  dtype and size before uploading. The server reads the bytes by the
  structure, so data of another dtype was stored as other values (integers
  written to a float array read back as denormal floats). Data that can be
  cast within its kind, such as a list of integers for a float array, is cast;
  other data raises `ValueError`.
- `patch_metadata` with a JSON Patch, whose operations may not be idempotent,
  follows the retry policy of appending rows: a request that may have reached
  the server is not retried. It was retried like any other request, so a
  lost response appended a list element twice.
- `Subscription.start_in_thread` raises the error when the connection is
  refused, for example for a node that does not exist or a credential that is
  not accepted. It waited forever.
- A bounded slice of `metadata_revisions`, such as `[0:2]`, returns that many
  revisions. The bound applied to the first page only, and every later page
  was appended.
- Appending to a table matches the appended columns by name, in SQL storage
  and in CSV files. SQL storage refused columns given in another order; a CSV
  file took them positionally. Columns that are not the table's are refused
  with HTTP 422, as are values that the columns' types cannot hold (previously
  HTTP 500). The first append to a CSV partition writes the header, which it
  left out, so the first row of data was read back as the header.
- Fix opening and registering existing Arrow tables. Infer structure from IPC
  schemas without loading row data, preserve the partition count, and support
  `from_uris` plus the `.arrow` and Feather v2 `.feather` extensions. Feather
  v1 and Arrow IPC streams (`.arrows`) are not supported.
- A full write to a table in Arrow storage raised after truncating the file,
  so the table read back empty.
- A table in SQL storage created with a `primary_key` but without
  `order_by_args` raised `UnboundLocalError` on every access.
- Reading a subset of a table's columns from SQL storage returns them in the
  requested order (previously in an arbitrary order), and an unknown column is
  refused with HTTP 400 (previously dropped without notice).
- Serialize database initialization on PostgreSQL with an advisory lock, so
  replicas starting at once against a fresh database no longer crash on
  colliding DDL.
- Fixed recursive deletion (`delete_contents(..., recursive=True)`) in SQLite
  catalogs created before the closure-table migration (`e05e918092c3`), which
  failed with `FOREIGN KEY constraint failed` because the foreign keys of
  `nodes` and `nodes_closure` did not cascade.
- Fixed deleting a node that a graph entity is bound to in a migrated
  catalog: the entity is now deleted along with the node, as in a fresh
  installation, instead of being left unbound.
- Fixed two authentication-database downgrade migrations on PostgreSQL:
  `d829476bc173` left a server-side cursor open on `api_keys`, so a later
  `ALTER TABLE api_keys` in the same `tiled admin downgrade-database` run
  failed; and `d88e91ea03f9` added `NOT NULL` columns without values, which
  failed on any table with rows.
- Creating a node responds with HTTP 409 only when its key exists. Every
  integrity error of the catalog database, such as a violated foreign key,
  was reported as a key collision.
- The `dt_units` of an array structure must be a datetime unit, such as
  `[ns]`, on a datetime or timedelta dtype (HTTP 422 otherwise). It was put
  into the numpy dtype string as given.
- Searching by spec on a SQLite catalog matches the spec name exactly. `%`
  and `_` in a name were wildcards, and matching ignored case.
- Write routes respond with HTTP 415, naming the supported media types, when
  the request has no `Content-Type` or one that cannot be deserialized for the
  structure family (previously HTTP 500). Parameters of the media type, such
  as a charset, are ignored in the lookup.
- `POST /metadata` with a data source that has assets responds with HTTP 400
  pointing to `POST /register` (previously HTTP 500).
- `PATCH /table/partition` on a table whose storage cannot append, such as the
  default Parquet storage, responds with HTTP 405 (previously HTTP 500).
- `page[cursor]` on a tree without cursor pagination, such as a `MapAdapter`,
  responds with HTTP 400 (previously HTTP 500).
- The `csrf` query parameter, an alternative to the `x-csrf` header, works
  (previously every request using it got HTTP 500).
- Exporting a sparse array as CSV, Parquet, XLSX or HTML works (previously
  HTTP 500).
- Parquet is also served as `application/vnd.apache.parquet`, the registered
  media type, which the system mime database of some platforms gives for the
  `.parquet` extension; exporting to a `.parquet` file name failed there with
  HTTP 406.
- Exporting a container to HDF5 writes each column of a table it holds as its
  own dataset, string columns included. Every column held the whole table.

### Changed

- The `tiled_csrf` and `tiled_api_key` cookies carry the `Secure` attribute
  when they are set over HTTPS.
- `GET /array/full` and `GET /array/block` compare the size of the requested
  data, known from the structure, with `response_bytesize_limit` before any
  data is read. A slice out of range for the array responds with HTTP 400.
- A zip archive uploaded to `PUT /awkward/full` has its member names checked
  against the form before any member is decompressed.

## v0.2.22 (2026-11-18)

### Security

This release addresses security issues identified by a frontier AI model. One
was also responsibly disclosed by Santosh Kumar Puppala (@Santoshkumarpuppala).
Some of them can be used without credentials, or by any user who can
read data. Every release since v0.1.0a54 is affected by at least one of them.
Updating promptly is recommended.

- The web UI route (`/ui/...`) served any file that the server process could
  read, without credentials, when the path contained `..` or was absolute. It
  now serves only the files of the UI distribution and responds with HTTP 404
  to anything else. True for /ui and /asset/bytes: This attack vector was
  considered, but the measures in place were not effective.
- `/asset/bytes` served files outside of a directory asset when
  `relative_path` contained `..`. It now responds with HTTP 400, also for a
  symbolic link that leads out of the asset's directory.
- The `/zarr/v2` and `/zarr/v3` routes did not check scopes, so a server that
  requires authentication answered requests that carried no credentials. They
  now require `read:data`, and `read:metadata` for the metadata documents, like
  the routes under `/api/v1`. Servers that allow anonymous access are unaffected.
- Uploading an awkward array as a zip archive wrote files outside of the
  node's directory when a member name contained `..` or was absolute, and an
  awkward form with such a `form_key` read files outside of it. Buffer keys are
  now used only if they are plain file names. An upload may hold only the
  buffers that the node's form names (HTTP 400 otherwise), and a form with
  unusable keys is refused when the node is created (HTTP 422).
- A node cannot be created with the key `.` or `..`, or a key containing `/`
  (HTTP 422). Below a container named `..`, the storage of new tables and
  awkward arrays was created outside of the writable storage directory.
  Creating a node below an existing container with such a key is refused too.
- In the Python client, `raw_export` wrote outside of the destination
  directory if the server sent a file name or a manifest entry that contained
  `..` or was absolute. It now raises `UnsafePath` for such a manifest entry
  and does not write a file with such a name.
- A WebSocket subscription with a `start` far below the current sequence made
  the server look up every sequence in between without giving up the event
  loop. With the in-memory streaming cache, one such request stopped the
  server from answering anything else, and it kept running after the client
  had disconnected. A `start` below -1 is now refused, the replay stops when
  the client disconnects, and it covers at most the most recent `max_replay`
  messages. `max_replay` is a new `streaming_cache` setting, 1000 by default.
- External files are served only from readable storage. The check compared
  paths as text, so a registered path that left a readable directory through
  `..` or a symbolic link was served, and `/asset/bytes` and `/asset/manifest`
  did not check at all. Paths are now compared after resolving `..` and
  symbolic links, and the check is made when a file is registered and whenever
  it is read or downloaded, with HTTP 403 on refusal. Registering a file
  outside of readable storage, which used to succeed and then fail on read, is
  refused. A file reached through a symbolic link that leads out of readable
  storage is no longer served unless the link's target is readable storage too.
  The same holds for every asset of a data source, also one that is not passed
  to the adapter. An asset URI without a scheme, which some adapters read as a
  path, or with a scheme that no readable storage of the server has, which
  some adapters would fetch from the network, is refused too; an object
  storage URI must be in a readable bucket.
- A registered HDF5 file could make the server read other files: through an
  external link, through the sources of a virtual dataset, and through a
  dataset whose raw data is stored in an external file, which can be any file
  at all. The server now follows external links and virtual dataset sources
  only into readable storage, and does not read a dataset with external raw
  storage. An entry that is refused is reported like a broken link (HTTP 410).
  A NetCDF file, which is an HDF5 file read by another library, is served only
  if it refers to no other file. Adapters used directly, outside of a server,
  are not restricted unless `readable_directories` is passed.

For a server that cannot be updated right away, the reverse proxy in front of
it can refuse the requests that the most exposed of these issues depend on.
The measures below were tested with nginx against a server without the fixes.
Apply each to the decoded and normalized path, as an nginx `location` does,
so that `/%75i/` is treated as `/ui/`. If Tiled is served under a path prefix,
the paths below come after the prefix.

- Refuse any request whose path has a `..` segment, also when it is written
  with `%2e`.
- `/ui/`: block it. To keep the web UI, refuse requests under it whose path, as
  the client sent it, contains `//`, `%2f`, `%2e` or `%5c`. A proxy that
  forwards the path unchanged does not protect this route by itself.
- `/zarr/`: block it. To keep Zarr access, require an `Authorization` header
  made of `Apikey` or `Bearer` and a credential, which Tiled then checks. A
  header with no credential after the scheme counts as no credentials. A key
  given in the URL or in a cookie no longer works under this rule.
- `/api/v1/asset/`: block it, or set `expose_raw_assets: false` in the Tiled
  configuration, which has the same effect.
- `/api/v1/awkward/`: block it. Awkward arrays can then be neither read nor
  written.
- `/api/v1/stream/`: block it. To keep streaming, accept the `start` query
  parameter only if it is made of digits, and refuse a query string that
  contains `%` or `+`. Refusing a leading `-` is not enough: Tiled reads `0-5`
  and `+-5` as negative numbers too.

These measures do not cover the files that a registered HDF5 file, or a
symbolic link in readable storage, refers to. Until the server is updated,
the directories that it reads should hold only files from trusted sources.
The fix to `raw_export` is in the Python client, which has to be updated
wherever it is used.

### Added

- Documentation page listing the Alembic revisions of the catalog and
  authentication databases required by each Tiled release, generated from the
  git tags when the documentation is built.
- OpenTelemetry tracing for the server, exported over OTLP. The example monitoring
  stack (`compose.monitoring.yml`) now includes an OpenTelemetry Collector, Jaeger,
  and Grafana Tempo (traces are sent to both backends), and the Collector also
  scrapes and re-exposes Tiled's Prometheus metrics.
- Emit OpenTelemetry spans for internal request phases (access control, read,
  tokenize, pack) so they appear as child spans in a request's trace, giving a
  per-request breakdown of where time is spent.
- Return the request's OpenTelemetry trace ID in the `X-Tiled-Trace-ID` response
  header (also on server errors, and exposed via CORS) when the request is
  traced, and include it in the Python client's error messages and in the server's
  log lines, so a failing or slow request can be looked up in the tracing backend.
  The request's span records the correlation ID (`X-Tiled-Request-ID`) as the
  `tiled.request_id` attribute, so the trace can also be found from it.
- Disable FastAPI's built-in OpenTelemetry auto-configuration
  (`telemetry={"auto_configure": False}`) so that, on FastAPI >=0.142, it does
  not register a second OTLP exporter alongside Tiled's own tracing pipeline and
  export every span twice.
- Emit OpenTelemetry spans for PostgreSQL queries (asyncpg for the catalog and
  authentication databases, ADBC for the storage database), Redis commands, and
  outbound HTTP calls (httpx: OIDC, webhooks, external policy servers), so
  external-service calls appear in traces. The example monitoring stack also
  generates a service graph viewable in Grafana, with Tiled's separate Postgres
  databases (catalog, storage, authn) and Redis shown as distinct nodes.
- New `KeyLike` query (`key_like` over HTTP) matching entries whose key
  contains, starts with, or ends with some text, selected by the `before`
  and `after` parameters (both true by default). Matching is case-sensitive
  and literal: no character acts as a wildcard. It is supported on SQLite and
  PostgreSQL catalogs. An empty key, or `before` and `after` both false, is
  rejected with HTTP 400 (and with `QueryValueError` when constructing the
  query in Python).

### Changed

- A new catalog database migration (`bfbcd5d137d0`) brings databases
  migrated from older versions in line with the schema that a fresh
  installation gets: `ON DELETE CASCADE` on the foreign keys of `entities`,
  and on SQLite also of `nodes` and `nodes_closure`; `NOT NULL` on the
  columns of `data_source_asset_association` (PostgreSQL); and index naming.
  Run `tiled catalog upgrade-database`. On SQLite, the migration rebuilds the
  `nodes`, `nodes_closure` and `entities` tables, which takes time
  proportional to their size.
- The `properties` column of `data_sources` is `NOT NULL` with default `{}`
  in the ORM, as it already was in migrated databases.
- A new authentication database migration (`967cde08e8a1`) makes
  `time_created` `NOT NULL` in `principals` and `roles` on PostgreSQL, as it
  is in the ORM and in the other tables. Run `tiled admin upgrade-database`.
- The test suite runs without warnings: async fixtures declare their event loop
  scope, test JWTs are signed with keys of the length RFC 7518 recommends, and
  expected warnings are asserted or filtered where they are raised. The flaky
  `test_internal_authentication_mode_with_password_clients` uses the client's
  own timeouts, as other tests that start a server do.
- CI runs pre-commit with current actions in place of the unmaintained
  `pre-commit/action`, which ran on the deprecated Node.js 20, and the
  container builds the web UI on the builder's platform (`$BUILDPLATFORM`).
- OIDC authenticators now verify id_tokens (and their `at_hash`) at login via
  `verify_login`, while `decode_token` only decodes access tokens.
- On PostgreSQL, the access-control filter passes the resolved tag ids as a
  single array parameter (`tag_id = ANY(...)`) instead of one bind parameter
  per tag. For principals with many tags this avoids huge, per-tag-count
  prepared statements, whose parameter-blind generic plans defeated the
  planner statistics.
- Tiled now manages its connection pools to tabular storage more correctly.
  Also, it is now not allowed to use two storage databases with the same
  database on different hosts.
- Database initialization with `init_if_not_exists` (the catalog, via
  `tiled.catalog.from_uri` and server configuration; and the authentication
  database, via server configuration) is now done in-process instead of by
  spawning a `tiled catalog init` or `tiled admin initialize-database`
  subprocess, which took about 1-2 s per call. For an in-memory SQLite catalog
  no initialization is done at all at this point, since it is transient and
  initialized at server startup. This speeds up server startup, `SimpleTiledServer`,
  and the test suite.
- `tiled.utils.Conflicts` now subclasses `ValueError`, and
  `ArrayClient.patch` raises `Conflicts` when the server reports a 409
  (e.g. the patch would overwrite data without `extend=True`), matching
  `RaggedClient.patch`. Code catching `ValueError` keeps working.
- Replace the `httpx` dependency with `httpx2`. Objects passed into Tiled,
  such as a custom `auth=` or `timeout=`, must now be `httpx2` types, and
  exceptions raised are `httpx2` exceptions. Python 3.10 is no longer
  supported, because httpx2 requires Python 3.11 or newer.
- Python 3.14 is now officially supported.
- String-valued enums (`StructureFamily`, `Kind`, `Endianness`, `Management`,
  `SparseLayout`, `Operator`, `ScopeName`, `EntryFields`, `PrincipalType`,
  `EnvelopeFormat`, `EventType`, `DeliveryOutcome`) now subclass
  `enum.StrEnum`. Comparison with plain strings, `.value`, and serialization
  are unchanged, but `str()`, `format()`, and f-strings of a member now give
  its value (e.g. `"array"`) instead of its qualified name
  (`"StructureFamily.array"`). Error messages that include these values
  change accordingly.
- Type annotations throughout use PEP 604 (`X | Y`) and built-in generics
  (`list[str]`) instead of `typing.Union`, `Optional`, `List`, etc., enforced
  by the ruff `UP` (pyupgrade) rules.
- A table in SQL storage cannot be registered as external data, which was
  never a supported use. The table name and dataset id of a registered table
  came from the client, so a client with the `register` scope could read the
  rows of any other table in the storage database, through the dataset id or
  through SQL placed in it, and deleting the node deleted those rows.
  Registering external data with a SQL storage format, or with an asset whose
  URI has the scheme of a database (which also let a file outside of readable
  storage be read), is refused with HTTP 403. Such a data source already in a
  catalog is not read, and deleting its node no longer deletes rows. Tables
  written through the server are unaffected. A table whose stored dataset id
  is not an integer, or whose stored table name holds characters other than
  letters, digits and underscores, is not read (HTTP 422).
- `PUT /data_source` changes only an externally managed data source of the
  node in the request, and keeps it externally managed. It used to accept the
  id of a data source of any node.

### Fixed

- Search requests (`/search`, `/search-deep`, `/distinct`) whose filter
  parameters for one query type were given different numbers of times, for
  example a query given twice with one of its parameters given only once, now
  get HTTP 400 with an explanation. Previously the server paired up values by
  position and silently dropped or misapplied queries. A query missing a
  required parameter now gets HTTP 400 instead of HTTP 500.
- Close the response compressor on every path. The server opened one for each
  compressible response but closed it only when it compressed the body, so
  small responses (sent uncompressed) and streams that ended early leaked one.
- Clear deprecation warnings raised by current releases of dependencies:
  SQLAlchemy 2.1 (the `noload` loader strategy on `Webhook.node`, JSON-typed
  operands of text and containment operators in full-text and specs queries,
  and a column-level `distinct()`), Alembic (`path_separator` in the generated
  `alembic.ini`), websockets 17.1 (the client's streaming connection is entered
  as a context manager), and pydantic (serializing an entry point loaded from
  a configuration string, such as `adapters_by_mimetype`).
- Treat `anyio.ClosedResourceError` as a normal disconnect in the
  test-client websocket wrapper: starlette >=1.0 raises it when receiving
  on a closed session, which previously killed streaming subscription
  worker threads with unhandled exceptions during test teardown.
- `DELETE /api/v1/asset/{path}?id=N` now refuses (409) the asset of a
  SQL-backed table. That asset is the storage database, shared by all such
  tables, so it can not be deleted; delete the node to remove its data.
- Accept `Authorization: Bearer TOKEN` on WebSocket connections. The handshake
  rejected any `Authorization` header that was not `Apikey SECRET` with a 400,
  so a client holding an access token could not send it as a header. The
  header is now dispatched on its scheme, matching the HTTP routes: `Bearer` is
  read as an access token, `Apikey` as an API key, and any other scheme is
  rejected with a 400 that is also logged on the server. The `access_token`
  query parameter still works, for browsers that cannot set headers, and an
  `api_key` query parameter is now accepted too, as on the HTTP routes.
- Fix construction of the `Principal` for WebSocket connections authenticated
  with an access token from an external (OIDC) provider, which raised
  `AttributeError` and surfaced as a 500.
- The Python client's subscriptions now authenticate the WebSocket with the
  session's own credentials: its API key if it has one, otherwise its access
  token as `Bearer`. Because a WebSocket handshake cannot prompt a refresh with
  a 401, an access token within a minute of expiring is refreshed before
  connecting. Only a session with neither falls back to minting a short-lived
  API key per connection, and only a key minted this way is revoked afterwards.
- Exporting a dataset reached through an HDF5 soft link writes the link
  again instead of a copy of the data it points at. A link whose target
  lies outside the node being exported keeps the link, so it does not
  resolve in the new file, where the data was copied before.
- Fixed `read_partition` on a table with a string column, which failed with
  a dtype mismatch (`object` in the structure, `string` in the data sent by
  the server). The eager client now fetches the partition directly, without
  dask; the dask client no longer checks the partition against the
  structure's meta, as `read` already did not.
- Iterating over `node.metadata_revisions` (e.g. `list(...)`) ends after the
  last revision instead of failing with `ValueError`, and fetches the
  revisions page by page rather than one request per revision. Indexing past
  the end raises `IndexError`.
- Fixed `ArrayClient.patch` on arrays whose shape is not a whole number of
  chunks. The check for writing past the end, and the new shape after
  `extend=True`, used the Zarr array's shape, which is rounded up to whole
  chunks, so a patch could silently grow the array or add fill values.
- Fixed serving HDF5 files that have an empty (null dataspace) attribute or a
  byte-string attribute that is not valid UTF-8. Either one made every node
  in the file fail to load. Empty attributes are now served as `null`, and
  non-UTF-8 byte strings are decoded as Windows-1252, or as Latin-1 when
  they are not valid Windows-1252 either.
- Webhook URL validation performed a reverse DNS lookup (a network round-trip)
  for every address the URL resolves to. It is now done only when the address
  is in a blocked network and `allow_delivery_hosts` is configured, the only
  case where its result is used.
- Fixed `database.init_if_not_exists: true` in the server configuration for an
  authentication database whose URI contains a password: the password was
  masked in the URI handed to the initialization step, which then failed to
  connect.
- Improved the deletion of large subtrees with many associated assets (PostgreSQL only).
- Fixed client-side accumulation of metadata revisions across pages: a slice
  spanning more than one page (more than 100 revisions) returned subsequent
  pages as nested lists instead of revision records.
- Fixed `CompositeClient.get_contents(maxlen=...)`, which kept requesting a
  `None` URL when the pages were exhausted before reaching `maxlen`.
- Fixed `from_context` (and therefore `from_uri`) ignoring
  `include_data_sources=True` in the initial metadata fetch, so a client
  pointed directly at a node could not see its data sources.
- Fixed the deprecation warning for the removed `prompt_for_reauthentication`
  parameter of `from_uri`, which was never emitted.
- Fixed a double slash (e.g. `/metadata//x`) in the links returned when
  creating a node, which the client then followed for subsequent requests.
- Fixed `ExternalPolicyDecisionPoint` allowing writes its policy service
  denied. A `{"result": false}` reply was not treated as a denial, so nodes,
  graph entities, and links were written anyway. Such writes now fail with
  403 (a GraphQL error for graph writes).
- Metadata queries on SQLite compare the stored JSON value with its own type
  again under SQLAlchemy 2.1 (e.g. `Eq("number", "0")` no longer matches a
  stored `0`), and the `sqlalchemy <2.1` pin is removed.
- `Eq(key, None)` and `NotEq(key, None)` work on SQLite (they raised an error)
  and, as on PostgreSQL, match an explicit JSON null but not a missing key.
- On SQLite, a `None` in an `In` or `NotIn` list matches an explicit JSON null
  but not a missing key, as `Eq`/`NotEq` and the in-memory adapter do.
- Fixed access tags approved by an external access policy failing with 403
  "Cannot apply access tags that are not defined" on nodes, graph entities,
  and links. Since v0.2.19, a tag needs a row in the catalog database, and
  only `user:` and `service:` tags got one on write. Tags an access policy
  approved now get a row on first use.
- Fix HTTP 500 error when exporting a table as HDF5 (`application/x-hdf5`).
  Tables now use a dedicated HDF5 serializer instead of the one for containers.
- `/asset/manifest` lists paths relative to the asset, as documented. It listed
  absolute paths on the server, which `/asset/bytes` refuses, so `raw_export`
  of a directory asset (a Zarr array, for example) wrote no files.
- `/asset/bytes` responds with HTTP 404, not 500, when `relative_path` names
  no file in the asset.
- In the Python client, `raw_export` logged a failed download and returned as
  if the export were complete, leaving files missing or cut short. It now
  attempts every file, removes any that was written only in part, and raises
  the first error.
- Writing to a node whose data is externally managed changed the registered
  files: a write or an append to a registered CSV file, Zarr array or directory
  of awkward buffers went to the source data. These requests are now refused
  with HTTP 405. An update that is only streamed (`persist=false`) is still
  accepted, since it does not touch the data.
- A location registered by a client is always externally managed. A client
  with the `register` scope could register a location on a data source marked
  as managed by the server, or change an external data source to managed with
  `PUT /data_source`, and the server then removed the registered file or
  directory when the node was deleted. Both are refused with HTTP 403. When a
  node is deleted, files are removed only from writable storage.

### Maintenance

- Fixed flaky `test_thread_lock`, which started its timer after the worker
  threads had already started.
- Commit `uv.lock` and `pixi.lock`. CI on pull requests and pushes installs
  the locked versions (`uv sync --locked`), so a new release of a dependency
  cannot break unrelated pull requests; the nightly scheduled run re-resolves
  to the latest releases (`uv sync --upgrade`) to catch such breakage early.
  Both lockfiles are refreshed by pull requests on the 1st and 15th of each
  month (Dependabot for `uv.lock`, a workflow for `pixi.lock`), skipping
  releases less than 3 days old (Dependabot's cooldown, and
  `exclude-newer = "3d"` in `pixi.toml`). `pixi.toml` now requires
  pixi >=0.83.0. Contributors who change dependencies should run `uv lock`
  (for `pyproject.toml`) or `pixi lock` (for `pixi.toml`) and commit the
  updated lockfile.

## v0.2.19 (2026-10-13)

### Added

- Expose the Deployment `strategy` in the helm chart, so that a deployment can
  use `Recreate` instead of the default `RollingUpdate`.
- Add a `DELETE /api/v1/asset/{path}?id=N` endpoint to dissociate a single
  asset from a node. If the asset is no longer referenced by any other data
  source, its catalog record is deleted; and, when it is internally managed,
  the underlying data (file, directory, object, or storage-database rows) is
  deleted as well. Mirrors node deletion: gated on `expose_raw_assets` and
  defaults to `external_only=true`, refusing to delete internally-managed data
  unless `external_only=false` is passed.
- Add `Container.register`, a synchronous client method to register external,
  server-accessible files as a single dataset (array, table, etc.).
- Add registration support for Parquet files.
- OpenTelemetry tracing for the server, exported over OTLP. The example monitoring
  stack (`compose.monitoring.yml`) now includes an OpenTelemetry Collector, Jaeger,
  and Grafana Tempo (traces are sent to both backends), and the Collector also
  scrapes and re-exposes Tiled's Prometheus metrics.
- Emit OpenTelemetry spans for internal request phases (access control, read,
  tokenize, pack) so they appear as child spans in a request's trace, giving a
  per-request breakdown of where time is spent.
- Disable FastAPI's built-in OpenTelemetry auto-configuration
  (`telemetry={"auto_configure": False}`) so that, on FastAPI >=0.142, it does
  not register a second OTLP exporter alongside Tiled's own tracing pipeline and
  export every span twice.
- Documentation: a user-guide page on validating metadata against custom specs
  via server configuration.
- ACL filtering by access tags ids resolved from access tag names on the server.
  The ids are passed as literals in the querries, which allows Postgres to use
  extended statstics to plan the query.
- `Container.search_deep(*queries, max_depth=None)` and the corresponding
  `GET /api/v1/search-deep/{path}` HTTP endpoint, which search all
  descendants of a node (at any depth), not just direct children. Multiple
  queries are combined with logical AND. Results are
  returned as a `DeepSearchResults` mapping keyed by path tuples relative
  to the search root. Supported by both the SQL catalog and `MapAdapter`,
  including `MapAdapter` trees with a catalog (or other container adapter)
  mounted at a sub-path, e.g. via `trees` configuration. Results are in default
  (database) order; sorting is not supported. Looking up a single result with
  `results[key]` scans the results and is linear in their number.
  Access policy is applied to every container between the search root and a
  match, as path traversal does for other routes, so a node is not returned
  (and its container's name not revealed) if a container above it is not
  visible to the requesting user. See
  [#1368](https://github.com/bluesky/tiled/issues/1368).
- Zarr arrays are served with `dims` taken from the store: Zarr v3
  `dimension_names`, or the `_ARRAY_DIMENSIONS` attribute on Zarr v2 arrays.
  An array with any unnamed dimension keeps `dims=None`.

### Changed

- Replace catalog `access_blob` column with a normalized `access_tags` table.
  Tags, grants, tag ownership, and node-tag associations now live in the
  catalog database; graph entities and links share the same tags table,
  but have their own association tables. Per-user principal tags replace
  user-owned blobs and are granted implicitly to their principals.
- `AccessTagsParser` and `AccessTagsCompiler` now discover and use the catalog
  database on both SQLite and PostgreSQL. Removed tag definitions retain their
  node associations but lose their grants, preventing transient configuration
  failures from erasing access-control information. The server remains
  compatible with older clients that use `access_blob`.
- Deployment note: this change includes four sequential catalog migrations
  (an intermediate blob-association schema, conversion to tags, a
  parent-scoped node-tag association, and naming adjustment). Apply the full
  migration chain without stopping at an intermediate revision. This also drops
  the old metadata index; deploy the improved replacement index from #1521
  as well.
- Object-storage (S3) tests now run against an in-process `moto` S3 server
  started automatically by the test suite, instead of requiring a MinIO
  container (whose image was removed from Docker Hub). Set `TILED_TEST_BUCKET`
  to point the tests at a real MinIO/S3 endpoint instead.
- The server depends on `PyJWT` instead of `python-jose` to sign and verify
  JSON Web Tokens.
- Remove `curl` from the container image; it was only used for health checks.
  The `compose.yml` and `compose.dev.yml` health checks now use `httpx`
  instead.

### Fixed

- Roll back catalog node creation when SQL identifier validation fails, so a
  corrected retry is not blocked by a partially-created node.
- Encode `application/json-seq` table exports with the RFC 7464 record
  separator and line-feed framing, preventing single-row sequences from being
  mistaken for a single JSON document by browser clients.
- Extend to zarr routes the previous fix for reads of array data whose
  on-disk shape has diverged from the shape recorded in the catalog
  structure, which can happen while an array is being extended
  (e.g. streaming appends).
- Make retrying of non-idempotent requests (create and append) safe against duplication.
- `distinct` on a catalog node counted nodes across the whole catalog instead of
  only the node's children. It is now scoped to the requested node.
- Fix the background task that purges expired Sessions and API keys. It
  crashed on its first run and was never retried, so expired entries
  (including the short-lived keys minted for websocket subscriptions)
  could accumulate until a Principal hit the API-key limit. Expired entries
  are now removed with a single bulk `DELETE`, so a large backlog is not loaded into
  memory. The task also purges expired PendingSessions (device-code login attempts).
- Deleting a Session is no longer blocked by a pending device-code login that
  still references it: `pending_sessions.session_id` is now `ON DELETE SET
  NULL`, so the reference is detached instead.
- On shutdown, the server now stops its background tasks, and waits for them,
  before closing the database connection pool. Closing the pool first could
  leave a background task running and hang shutdown.
- `from_uri` applies its `timeout` and `trust_env` arguments, or the default
  timeouts when none are given, to the first request it makes to an `http://` URI.

## v0.2.18 (2026-09-02)

### Changed

- Refactor the experimental graph API to tie entities to catalog nodes by
  `nodePathParts` (a list of key segments) instead of by the internal `nodeId`.
  Internal catalog node ids are no longer exposed to clients: `createEntity`
  and `updateEntity` take a `nodePathParts` and the server resolves it to the
  node's id, the `catalogNodeId` query is removed, and an entity now reports a
  read-only boolean `isNodeBound` in place of `nodeId`. Passing a
  `nodePathParts` that names no existing node raises an error.

### Fixed

- Fix `TypeError: Type is not JSON serializable: bytes` when serializing a
  table with a bytes-dtype (numpy `S`) column to `application/json` or
  `application/json-seq`. Such values are now decoded to strings.
- Fix reads of array data whose on-disk shape has diverged from the shape
  recorded in the catalog structure, which can happen while an array is being
  extended (e.g. streaming appends).
- Fix a regression where opening a URL with an `?api_key=...` query parameter
  in the web UI redirected to the login page instead of authenticating. This
  now also works in single-user (`--api-key`) mode, where the server exposes no
  `/auth` routes: the web UI detects the API-key cookie session by probing a
  protected endpoint rather than `/auth/whoami`.
- Reading of individual partitions of multi-partitioned tables.
- Fix the client showing a spurious "Retrying…" indicator (and a misleading
  "Retry scheduled" debug log) when a request failed with a *non-retryable*
  error, such as a 4xx response or `CannotRefreshAuthentication` during a normal
  first-time login. The underlying retry context manager captures every
  exception before deciding whether to retry, so the indicator was being driven
  off exception capture rather than an actual retry. The indicator now appears
  only when a retry genuinely occurs.
- Render `NaN` as transparent pixels.
- Fix client-side reading of reversed array slices that reach the start of an
  axis (e.g. `arr[::-1]`) when the selection is large enough to be fetched in
  multiple requests.
- Fixed regression in configuration parser, which had mistyped the catalog
  configuration `adapter_by_mimetype` resulting in a spurious error.
- Resolve issue where creating a streaming subscription would cause the server
  to hang indefinitely on close. Added an additional asyncio task that watches
  for disconnects and breaks out of the `buffer_live_events` loop when the
  connection is closed. Also added a test to verify that `server.close()` does
  not hang with an open streaming subscription.

## v0.2.17 (2026-08-25)

### Fixed

- Fix the client ignoring the `HTTP_PROXY`, `HTTPS_PROXY`, and `NO_PROXY`
  environment variables. Because Tiled supplies a custom `httpx` transport (to
  enable client-side response caching), httpx's built-in proxy resolution was
  bypassed, so proxied requests (e.g. to an external OIDC provider) never went
  through the configured proxy. The transport now honors these environment
  variables. This can be disabled via the new `trust_env=False` parameter on
  `from_uri`. As part of this fix, the client's `verify` setting is now applied
  to the underlying transport (previously it was silently ignored when the
  custom transport was in use).
- Fix `check_scopes` incorrectly requiring every request under a
  `ProxiedOIDCAuthenticator` (e.g. `EntraAuthenticator`) to carry the full set
  of scopes known to the authenticator (the union of all scopes in
  `scopes_map`). This broke scope-restricted API keys, which legitimately hold
  only a subset of scopes. Authorization is now enforced solely against the
  scopes each endpoint requires.

## v0.2.16 (2026-08-21)

### Changed

- `ProxiedOIDCAuthenticator` now accepts a `scopes_map` parameter (previously
  available only on `EntraAuthenticator`) and translates identity-provider
  scopes into Tiled scopes when decoding tokens. Its effective `scopes` are the
  union of any explicitly-configured `scopes` and the Tiled scopes granted via
  `scopes_map`. When `scopes_map` is omitted, behavior is unchanged (the token's
  native scopes are used).

### Fixed

- Fix precedence of scope check for `ProxiedOIDCAuthenticator`.
- If refreshing access tokens yields `400 Bad Request`, clear the cached tokens
  and prompt for login.

## v0.2.15 (2026-08-11)

### Added

- Support clustered Redis for high availability.
- Add client_secret,redirect_on_success,redirect_on_failure to
  ProxiedOIDCAuthenticator. This is to allow login using Tiled-UI
- Allow configuration of user_id_claim for OIDCAuthenticator
- Lazy asset resolution for array datasets backed by many files: reading a
  slice or block now resolves only the assets (files) the read touches,
  computed purely from the structure geometry, instead of materializing every
  asset row to build the adapter. (#1463)
- Parallel, memory-bounded reads for many-file sequence datasets: files are
  read concurrently and reduced per file before stacking, so peak memory stays
  bounded regardless of how many files a slice spans. Tunable via the
  `TILED_SEQUENCE_IO_WORKERS` and `TILED_SEQUENCE_READ_BATCH_BYTES` environment
  variables. (#1463)
- Add a new feature that stores a graph of links into the catalog database. Adds strawberry
  as a dependency. Import/search/export of graph links is accomplished through graphql.

### Changed

- Server-side `CatalogNodeAdapter.data_sources` is now an async method taking
  `include_assets` (default `False`) so common metadata and structure paths no
  longer load asset rows; callers that need assets must
  `await data_sources(include_assets=True)`. (#1463)

### Fixed

- Improve webhook handling to enable adding additional blocked networks and
  allow specification of hostnames that are allowed to receive webhooks despite being
  on a blocked network.
- Fix the `raw_export` download progress bar, which showed a wrong total (e.g.
  `1,257,333,024/100 bytes`) and did not advance during the transfer. The bar
  now seeds each task's total from the known asset size, and raw-asset downloads
  no longer negotiate `blosc2` (whose client decoder buffers the whole response
  in memory and emits it only at the end, freezing the bar and spiking memory).
  Downloads instead stream via `zstd`/`gzip`; pass `compression=False` to
  `raw_export` to download uncompressed (`Accept-Encoding: identity`).
- Fix truncation of `blosc2`-encoded downloads at exactly 65536 bytes. Streaming
  responses (e.g. `raw_export` of a `bytes` node via `/asset/bytes`) are emitted
  in 64 KiB chunks, and the server compresses each chunk into an independent
  blosc2 frame. The client `Blosc2Decoder` decoded only the first frame; it now
  walks every concatenated frame and reassembles the full payload.
- Fix the webhook `history` and `delete` endpoints when a catalog is mounted under
  a sub-path (the `trees:` config form).
- Skip the `array-ref` streaming-cache update in `put_data_source` when the
  data source is not an array.
- Tolerate unknown fields on the client side when decoding server JSON into
  `Asset`, `DataSource`, `Spec`, and structure dataclasses (`AwkwardStructure`,
  `TableStructure`, `ContainerStructure`). Unknown keys are dropped and logged
  at DEBUG so a client can talk to a newer server without crashing on
  fields it does not recognize.
- Widen `assets.size` from `INTEGER` (int32) to `BIGINT` (int64) so the
  server can register single files larger than ~2.1 GB without an
  `int32 out of range` error from PostgreSQL. Includes an alembic
  migration; SQLite is unaffected (its `INTEGER` affinity already stores
  64-bit values).
- Ensure required scopes are present for actions when using ProxiedOIDCAuthenticator.
- Restore layer-cache reuse when building the container image, which
  previously rebuilt almost from scratch on every commit.
- Fixed typo in the loggging from authenticators

## v0.2.14 (2026-07-08)

### Fixed

- Including a check for authentication links when running whoami to allow for a
  graceful message when authentication links are not present.
- Strengthen the server-side backcompatibility. Strip the newly added `Asset.size` field
  from metadata responses when the request comes from a `python-tiled` client older than
  v0.2.13, whose `Asset` dataclass has no `size` field and would otherwise crash
  in `DataSource.from_json` with an unexpected keyword argument.


## v0.2.13 (2026-07-07)

### Fixed

- Expand the functionality of HDF5Adapter to handle `object`-dtyped data:
  variable-length strings are coerced to fixed-length bytes, non-string object
  dtypes (e.g. vlen arrays) fall back to an empty placeholder that preserves
  the original shape.
- The metadata revisions endpoint now reports the total revision count, so
  all revisions can be paged through via the API.
- Surface `Asset.size` (the byte length of each underlying file) on the
  `Asset` API model. `tiled register` populates it via `os.stat()` for
  non-directory `file://` assets walked from the local filesystem. For
  assets in object storage, callers can compute size via the new
  `tiled.storage.size_from_uri` helper, which dispatches to `os.stat()` for
  `file://` URIs and `obstore.head()` for `s3://`/`az://`/`gs://`. The
  corresponding ORM column has existed since the catalog schema was
  created but was previously never written or read.
- New `bytes` structure family for cataloging opaque byte payloads that lack a
  useful logical structure (PDFs, firmware blobs, proprietary binary formats, etc.).
- `BaseClient.raw_export()` accepts a `MutableMapping` (e.g. a `dict`) as its
  destination, streaming each asset into an in-memory `io.BytesIO` keyed by
  the on-disk-equivalent layout (`<filename>` for a single asset;
  `<asset_id>/<filename>` for multi-asset nodes). No filesystem I/O is performed in this mode.


## v0.2.12 (2026-06-16)

### Added

- Rich progress bar shown during multi-chunk array, dataframe, and dataset
  fetches. The bar is transient and only appears in interactive sessions
  (REPL, IPython, Jupyter). It can be disabled per-context or globally.
  Jupyter notebooks use Rich's HTML display path to avoid duplicate lines.
- Animated retry spinner shown on stderr whenever a stamina retry is scheduled
  for any tiled client request (connection failures, 5xx errors, 429 rate limits).
  The spinner is animated in Jupyter notebooks as well as TTY terminals.
- Respect the `Retry-After` header on HTTP 429 (Too Many Requests) responses.
- Support for interacting with irregular-shaped numeric arrays via
  [`ragged`](https://github.com/scikit-hep/ragged).
- Fail fast instead of retrying on deterministic client request errors that a
  retry cannot fix: an unsupported URL scheme and an invalid request such as an
  illegal header value.

### Fixed

- Fixed authentication check in from_context to prevent the user from being re-prompted to login.

### Fixed

- Ensuring that the metadata parameter value entered when calling update_metadata is of the proper type (will serialize as a JSON object) before altering the metadata.


## v0.2.11 (2026-05-27)

### Added

- Utility methods for fetching chunked arrays for a given slice.
- Added `max_connections` parameter to `Context` (and `Context.from_app`) to
  cap the number of simultaneous outgoing HTTP connections and concurrent
  data-fetch requests (array chunks, dataframe partitions) issued by dask
  workers. The default is 16. This prevents spike loads on the server when
  computing large dask arrays or dataframes. The limit is enforced by both an
  `httpx.Limits` connection pool on the HTTP client and a `threading.Semaphore`
  acquired inside `_get_slice`, `_get_block`, and `_get_partition`.
- Deterministic row ordering in SQL-based adapters when `order_by_args` is
  specified in the data source parameters; the `primary_key` parameter allows
  to enforce the uniqueness of rows in the table.


## v0.2.10 (2026-05-22)

### Added

- Cursor-based pagination for catalog containers on the default sort order.
  The server now uses the node `id` as an opaque cursor, eliminating the
  duplicate-and-skip problem that offset pagination suffers when items are
  inserted concurrently. Non-default sort orders continue to use offset
  pagination. Clients that supply `page[offset]` on the default sort are
  transparently migrated to cursor pagination from the second page onward.
  The new `page[cursor]` query parameter is accepted alongside the existing
  `page[offset]` and `page[limit]` parameters; supplying both at once is
  rejected with HTTP 400.
- Support for slicing arrays backed by multipart adapters with modified shapes
- OIDC Authenticator for Azure Entra
- Add more administrative CLI commands centered around the creation of service
  principals and their API keys
- Including `metadata` field in NodeTabs item fetch for spec views in the web UI

### Fixed

- Display of color images in the web UI array viewer.
- JSON serialization of tables now correctly handles numpy scalar types
  (e.g. `float32`, `int64`), pandas nullable types (`pd.NA`), `NaT`, and
  `Timestamp` when using the `orjson` backend.
- A `mount_node` referencing a nonexistent path in the database no longer causes
  silent data corruption. The server now raises a clear error at startup if the
  mount node does not exist.
- Writing chunked (dask) arrays with single chunk along all dimensions
- OIDC authenticator was not quite compliant and was incompatible with
  at least some providers including Azure and ORCID.
- Improved performance of reading zarr arrays when slicing by avoiding reading
  the full arrays into memory, but using slice composition instead.
- Ensure that JSON payloads in streaming endpoints is properly decoded.
- A bug in `TiledAuth` when `token_directory` is `None` caused an
  error during token refresh.
- Resolve syntax error caused by a return statement in a finally block
  on Python 3.14+.

### Changed

- Array client fully supports slicing when communicating with the server
  and only fetches the data needed to satisfy the slice.
- CSVArrayAdapter supports reading heterogenous tables as structured arrays
- Stream updates are processed using a single worker thread, by
  default, in order to guarantee that they are processed in order.
- Refactored AwkwardAdapter to generalize its array buffer storage.
- WebUI: fetch grayscale images as `application/octet-stream` instead of
  `image/png` and apply optional colormap and log-normalization client-side.
- WebUI: reduce the number of significant digits to 4 when displaying numeric
  values.

### Added

- Authentication support in the web UI: login page with password and OIDC
  provider support, token persistence with automatic refresh, authenticated
  image loading and file downloads, and user menu with logout.
- Tests for the WebSocket endpoints that stream tabular data.
- New server config option `create_mount_nodes_if_not_exist` (default `false`)
  that auto-creates missing intermediate container nodes when a `mount_node`
  path does not exist in the database. Also settable via the
  `TILED_CREATE_MOUNT_NODES_IF_NOT_EXIST` environment variable.
- Tests for the WebSocket endpoints that stream tabukar data.
- WebSocket "first message" authentication: clients can now authenticate
  WebSocket connections by sending credentials in the first message instead
  of exposing tokens in query parameters (#1138).

## v0.2.7 (2026-02-27)

### Fixed

- A potential race condition when subscribing to an already started stream
  and receiving replayed messages before the subscription is fully set up.
- Tests and examples that use example config files; specifically an external
  NeXus file used as an example of the structure is generated dynamically at
  test time now.
- Type hint for `readable_storage` parameter for `SimpleTiledServer` indicated it
  should be a string or `Path`, but it actually was required to be a list of strings
  or list of `Paths`. This has been fixed.
- Missing docstring for `readable_storage` parameter added.
- Missing `properties` field in the `put_data_source` method on the adapter.
- Web frontend image retrieval for 2D arrays with downsampling.

### Changed

- The `start_in_thread` method of `Subscription` now waits until the WebSocket
  connection is established before returning.
- Allow for passing a single string or `Path` to `SimpleTiledServer`'s `readable_storage`
  parameter. Generally, when using `SimpleTiledServer` one usually just passes `/tmp` or
  `tmp_path` in unit tests.
- Unit test that confirms that the `readable_storage` setting works as expected, with
  it being passed as a string, `Path`, list of strings, or list of `Path`s.
- Cancel previous CI runs on a PR when further commits are pushed to reduce
  CI processing time.

## v0.2.7 (2026-02-27)

### Fixed

- Raise an error with a suitable message when trying to create an API key
  on a server that does not support it.
- Backwards compatibility with older servers that do not support the `properties`
  field in `DataSource` objects. The client will now omit this field when
  communicating with servers older than v0.2.4.

## v0.2.6 (2026-02-24)

### Fixed

- Explicitly specified `"Content-Type": "application/json"` in the request
  headers to comply with stricter payload parsing in FastAPI >= 0.132.0.
- Servers started by the new function `tiled.client.simple` did not stop
  cleanly at interpreter shutdown, causing a hangup.

## v0.2.5 (2026-02-20)

### Added

- A new function `tiled.client.simple` provides a convenient method for
  obtaining a client backed by a `SimpleTiledServer`.

### Changed

- The `SimpleTiledServer` no longer prohibits multiple servers per process.
  This is convenient for rapidly iterating with new temporary servers.
- The `SimpleTiledServer` supports streaming, via the in-memory TTL cache
  introduced in v0.2.4.

## v0.2.4 (2026-02-18)

### Added

- Support for including custom FastAPI routers via a new `routers` configuration
  field at the server level.

### Changed

- Arrays accessed by `ArrayAdapter`, its subclasses, and related adapters (e.g. `HDF5ArrayAdapter`,
  `FileSequenceAdapter`) are reshaped by default to match the shape declared in the
  associated structure, where possible.
- Removed support for Python 3.9, which reached its end of life in October 2025.
- When creating an access-tag restricted API key, the `inherit` scope is no longer valid to request. Instead, the specific scopes desired for the key should be requested.

### Fixed

- Error handling in `tiled.client.download._download_url`.
- Slow performance when deleting nodes in large catalogs with many nodes.
- Add `properties` field to the DataSource object and table, to store additional
  metadata about the data source (e.g. array chunking information).

## v0.2.3 (2025-12-17)

### Added

- Add ExternalPolicyDecisionPoint for authorization and an example with Open Policy Agent
- Subscriptions retry connecting if the websocket connection is interrupted.
- React UI supports server-side sorting.

### Changed

- Rename "create" scope to the more explicit "create:node"
- Split "apikeys" scope into "create:apikeys" and "revoke:apikeys" scopes

### Fixed

- Slicing on a CompositeClient previous always returned the full results.
  Now it slices as expected.
- Made provision for forks of the repository to publish Helm charts.
- Allow clients to register standalone data directories as single nodes
  (e.g. Zarr stores) directly rather than discovering them by walking their
  parent directory.
- Fix regression that broke registering files at a prefix.
- Servers that allow anonymous access (i.e. `--public`) allow streaming
  subscribers to connect without authentication.

## v0.2.2 (2025-11-25)

### Changed

- Deletion of nodes or metadata revisions now requires deletion scopes.

### Fixed

- In-memory SQLite databases are connection pooled / cached.
- Addressed backward-incompatible changes in dependencies `fastapi` and `minio`.
  rather than writing scopes.
- Pinned down pydantic-settings until breaking changes can be addressed.
- Writing I/O calls in the Zarr adapter were blocking the server event loop;
  they are now properly on a thread.

## Fixed

- Fixed a couple of bugs in the example config, to restore it to working order


## v0.2.1 (2025-11-12)

### Added

- Optional `persist` query parameter to PUT and PATCH /array/... routes, and
  the corresponding DaskArrayClient methods: `write`, `write_block`, `patch`.
- Added new delete:node and delete:revision scopes

### Changed

- The public demo hosted by NSLS2 has moved from `tiled-demo.blueskyproject.io`
  to `tiled-demo.nsls2.bnl.gov`, for purely practical reasons. (It is easier to
  manage the deployment and associated certificates.) **The demo remains
  world-public, with no login required.** This change affects some
  documentation and one test.

## v0.2.0 (2025-10-29)

### Added

- Tests to ensure that CSVAdapter can be used with a subset of columns.
- `locking` key-word argument in HDFAdapter and HDF5Adapter.
- Support for streaming uploaded tabular data.

### Changed

- Enable Tiled server to accept bearer access tokens for authentication.
- Modernize implementation of Device Code Flow.
- The websocket messages contain a `"type"` field and are not formally
  specified and validated using pydantic models in `tiled.stream_messages`.
- In previous releases, the method `Subscription.start` launched a background
  thread. This was renamed to `Subscription.start_in_thread`. Now
  `Subscription.start` blocks the current thread, leaving any thread management
  up to the caller.
- Encapsulated redis code in adapter.py into a StreamingCache object
- Renamed `Subscription.stop` to `Subscription.disconnect`.
- In `Subscription`, use a configurable `concurrent.futures.Executor` to
  execute callbacks.
- Removed `Subscription.add_callback`, replaced by separate callback registries
  connected to specific types of updates:

  ```python
  Subscription.stream_closed  # writer-initiated
  Subscription.disconnected  # subscriber-initiated
  ContainerSubscription.child_created
  ContainerSubscription.child_metadata_updated
  ArraySubscription.new_data
  TableSubscription.new_data
  ```

- The signature of subscription callbacks has been changed. The
  connection-related callbacks `stream_closed` and `disconnected`
  receive `f(subscription: Subscription)`. The other callbacks
  receive an instance of `tiled.client.stream.LiveUpdate`,
  which provide a reference to the subscription
  `update.subscription`, all the data from the websocket message,
  and update-specific convenience methods such as
  `LiveContainerUpdate.child()` when a new child is created in a
  container and `ArraySubscription.new_data()` or
  `TableSubscription.new_data()` to conveniently access an array
  or table respectively.

### Fixed

- Prevent exception when serving asset from a node if stat_result already found
- Column names in `TableStructure` are explicitly converted to strings.
- Ensure that structural dtype arrays read with `CSVAdapter` have two dimensions, `(n, 1)`.
- Updated minimum version of starlette, which implements new (standard) names
  for HTTP status codes
- Allow extra kwargs to be passed to `HDF5ArrayAdapter` when intialized via `HDF5Adapter`
  with an explicit `dataset` parameter.
- Prevent exception when serving asset from a node if stat_result already found
- Fix bug in reading dask-backed `CompositeClient`.

### Refactored

- Use common base type for all access policy types


## v0.1.6 (2025-09-29)

### Fixed

- Resolved circular dependency in `tiled.storage`.


## v0.1.5 (2025-09-26)

### Added

- Monitoring of pool overflow and max-out events.

### Fixed

- Additional kwargs (`include_data_sources`, `queries`, `sorting`) propagated to
  the instantiated container when calling `CompositeClient.base`.
- Fix AuthN database connection lifecycle management. Connections were being
  held for the duration of the request cycle; now they are released immediately
  after use.


## v0.1.4 (2025-09-24)

### Fixed

- A regression in v0.1.1 broke the ability of adapters to add custom endpoints
  on the server, which is used by legacy databroker to add a `/documents`
  endpoint.


## v0.1.3 (2025-09-24)

### Added

- Monitoring of the number of connections in the database pools.

### Changed

- Implemented a process-global connection pool for catalog databases, similarly
  to the connections to authN database.

### Fixed

- A regression in v0.1.1 disallowed specifying `allow_origins`, `specs`, and `trees`
  across multiple files. (This can be useful for config.d-style configuration
  where different config files are managed by different stages of configuration
  management.)
- A regression in v0.1.1 disallowed specifying
  `tree: databroker.mongo_normalized:MongoAdapter.from_uri` or in fact
  specifying any method (e.g. classmethod constructor) as a tree.


## Unreleased

### Changed

- `Subscription.add_callback` and `Subscription.remove_callback` now
  return the `Subscription` instance, enabling this:

  ```py
  sub.add_callback(f)
  sub.add_callback(g)
  sub.start()
  ```

  to be written as:

  ```py
  sub.add_callback(f).add_callback(g).start()
  ```


## v0.1.2 (2025-09-17)

This release temporarily pins backs the version of the depedency DuckDB to
avoid breakage (seemingly unintended) to documented behavior.


## v0.1.1 (2025-09-10)

### Fixed

- In the Tiled container image, the React UI was misplaced and thus
  did not function.
- The Tiled container image was missing some client-side dependencies needed to
  run the `tiled serve directory ...` command.

### Changed

- Internally, pydantic is used to parse configuration.


## v0.1.0 (2025-09-04)


### Added

- Convenience method `subscribe` on client `Container` and `ArrayClient`
  returns an experimental `Subscription`. See the new Streaming tutorial
  for usage.

### Changed

- Client method for writing tabular data into external files, `write_dataframe`,
  is deprecated and renamed `write_table`.
- The order of arguments in the `write_partition` and `append_partition` methods.
- The experiment `Subscription` object now takes where to start as an argument
  to `Subscription.start` instead of at initialization time.

### Fixed

- Handling for certain catalog edge cases when building the nodes_closure table.
- Enforce validity checks when adding appendable tables to "composite"-spec'ed containers.

## v0.1.0-b39 (2025-08-28)

### Fixed

- Default paraneter (`None`) for the `patch` parameter in `PUT /data_source` endpoint.


## v0.1.0-b38 (2025-08-28)

### Fixed

- Critical bug in new `tiled.access_control` code, missing `__init__.py`.


## v0.1.0-b37 (2025-08-28)

### Added

- The access tags compiler and db schema have been upstreamed into Tiled
- API keys can now be restricted to specific access tags
- New unit tests covering the new access policy and access control features
- Experimental support for streaming array data over a websocket endpoint.
  Documentation to follow.

### Changed

- Remove `SpecialUsers` principals for single-user and anonymous-access cases
- Access control code is now in the `access_control` subdirectory
- `SimpleAccessPolicy` has been removed
- AuthN database can now be in-memory SQLite
- Catalog database can now be shared when using in-memory SQLite
- `TagBasedAccessPolicy` now supports anonymous access
- `AccessTagsParser` is now async
- `toy_authentication` example config now uses `TagBasedAccessPolicy`
- Added helpers for setting up the access tag and catalog databases for `toy_authentication`

### Fixed

- Access control on container export was partially broken, now access works as expected.


## v0.1.0-b36 (2025-08-26)

### Changed

- Demoted the `Composite` structure family to `composite` spec.
- Typehint utils collection implementations


## v0.1.0-b35 (2025-08-20)

### Changed

- Optimized the calculation of an approximate length of containers.

### Added

- The project ships with a pixi manifest (`pixi.toml`).
- Connection pool settings for catalog and storage databases.

## v0.1.0-b34 (2025-08-14)

### Fixed

- In the previous release, v0.1.0-b32, a catalog database migration script (for
  closure tables) ran successfully on some databases but on others it could
  fail. As designed, the failure mode was a clean rollback, leaving the
  database correct but unchanged. This release repairs the migration script; it
  should be re-run on any databases that could not be upgraded with the previous
  release.

## v0.1.0-b33 (2025-08-13)

_This release requires a database migration of the catalog database._

```none
tiled catalog upgrade-database [postgresql://.. | sqlite:///...]
```

### Added

- Endpoints for (read) data access with zarr v2 and v3 protocols.
- `data_type` and `coord_data_type` properties for sparse arrays in `COOAdapter`
  and `COOStructure`.

### Changed

- Refactored internal server function ``get_root_tree()`` to not use FastAPI
  dependencies injection
- The logic of hierarchical organization of the Nodes table in Catalog: use the concept
  of Closure Table to track ancestors and descendands of the nodes.
- Shorter string representation of chunks in `ArrayClient`.
- Refactored internal Zarr version detection
- For compatibility with older clients, do not require metadata updates to include
  an `access_blob` in the body of the request.

### Fixed

- Uniform array columns read from Postgres/DuckDB are now aggregated to an
  NDArray (e.g. scanned `waveform` PVs)
- Support for deleting separate nodes and contents of containers in client API.
- The database migration in v0.1.0-b27 was incomplete, and missed an update to
  the `revisions` table necessary to make metadata updates work correctly.
  This is resolved by an additional database migration.
- Correct indentation of authenticator args field in the service config schema
  and ensure it correctly validates configurations.


## v0.1.0-b32 (2025-08-04)

This release is identical to the previous one; it was made to fix our
continuous deployment processes.


## v0.1.0-b31 (2025-08-01)

### Added

- Pooling of ADBC connections to storage databases.
- An index on the `node_id` column of the `data_sources` table.

### Fixed

- Make devcontainer work out of box to run e.g. tiled serve demo
- Tests were missing assertions to verify expected outcomes
- Combining multiple hdf5 files containing scalar values by HDF5Adapter.
- Make principal type hints consistent in router
- Typehinted database access methods
- Explicit type conversion in SQL adapter when appending to an existing table.

## v0.1.0-b30 (2025-07-18)

### Changed

- Refactored internal server function ``get_entry()`` to not use the FastAPI
  dependencies injection
- Updated front-end dependencies, and updated node version used for building
  front-end.

### Fixed

- Restored authentication check for API key
- Updated usage for change in Zarr 3.x API.
- Improved error message if config location is non-file


## v0.1.0-b29 (2025-06-06)

### Added

- It is now possible to explicitly control the page size used for fetching
  batches of metadata, e.g. `client.values().page_size(N)`.
- Writable tabular SQL storage in SimpleTiledServer.
- The `pyproject.toml` now includes integration with [pixi](https://pixi.sh/).

### Fixed

- An auth bug that prevented a user to create a table with empty access_tags.
- When accessing a small number of results, the page size is set appropriately
  to avoid needlessly downloading additional results.
- The `tiled serve config ...` CLI command silently ignored `--port 0` and
  used the default port (`8000`).

## v0.1.0-b28 (2025-05-21)

### Changed

- Accept (allowed) special characters in SQL column names, e.g. "-".
- The large `TagBasedAccessPolicy` class introduced in the previous release
  was refactored into separate objects.

## 0.1.0-b27 (2025-05-08)

_This release requires a database migration of the catalog database._

```none
tiled catalog upgrade-database [postgresql://.. | sqlite:///...]
```

### Added

- New access policy `TagBasedAccessPolicy` which introduces more robust
  authorization based on the concept of tagging. When this policy is used,
  access to data is controlled by the node's `access_blob` (i.e the tags applied
  to that node).
- Added new `access_blob` column to catalog database, in support of the new
  authorization. This blob typically contains one of: resource owner (creator),
  or a list of access tags.
- Added new filter type `AccessBlobFilter` which filters nodes based upon their
  `access_blob` contents. In support of the new authorization.

### Changed
- Tiled now accepts a single `access_control` configuraton for the entire
  server, only. Access policies are now a server-wide singleton used for
  all access requests. Access control can no longer be specified on
  individual trees.
- Removed `path_parts` arg from access policy signatures and related.
- Effective scopes for the principal (from authN) are now threaded into
  access policies and related.
- Removed `access_policy` from `MapAdapter` and `CatalogAdapter`; accesss policies
  are now set server-wide only.

## 0.1.0-b26 (2025-05-07)

### Added

- New query parameter `drop_revision` on endpoints `PUT /metadata/{path}`
  and `PATCH /metadata/{path}`. If set to true, the version replaced by
  the update is _not_ saved as a revision. This is exposed in the Python
  client via a new keyword-only argument `drop_revision` in
  `update_metadata`, `patch_metadata`, and `replace_metadata`.

### Fixed

- A critical bug in the `mount_node` feature introduced in the
  previous release prohibited the server from starting when
  `mount_node` was used with a PostgreSQL database.
- Accept (allowed) special characters in SQL column names, e.g. "-".

## 0.1.0-b25 (2025-05-06)

### Added

- New optional parameter to catalog configuration, `mount_node`
  enables mounting different sub-trees of one catalog database
  at different prefixes. This is an advanced feature to facilitate
  migration from many catalogs to one. See
  `tiled/_tests/test_mount_node.py` for usage.

## 0.1.0-b24 (2025-05-06)

### Added

- Support for reading numpy's on-disk format, `.npy` files.

### Changed

- In server configuration, `writable_storage` now takes a list of URIs,
  given in order of decreasing priority.
- Adapters should implement a `supported_storage` attribute, as specified
  in `tiled.adapters.protocols.BaseAdapter`. This is optional, for
  backward-compatiblity with existing Adapters, which are assumed to
  use file-based storage.

### Fixed

- When using SQL-backed storage and file-backed storage, Tiled treated SQLite
  or DuckDB files as if they were directories of readable files, and
  included them superfluously in a check on whether assets were situated
  in a readable area.
- Update data_sources in the client after receiving a response from the server.
  Removed the (unused) `data_source` parameter from the `PUT /data_source/`
  endpoint; the id of the updated data source must be included in the structure
  within the body of the request.

## 0.1.0-b23 (2025-04-24)

### Added

- New query type `Like` enables partial string match using SQL `LIKE`
  condition.

### Changed

- Exposed `Session.state` information from database to enhance custom access
  control developments.

## 0.1.0-b22 (2025-04-21)

### Added

- Tiled now retries HTTP requests that fail due to server-side (`5XX`) or
  connection-level problems.
- Support for `async` streaming serializers (exporters)

### Changed

- Iteration over a `Composite` client yields its (flattened) keys, not its
  internal parts. This makes `__iter__` and `__getitem__` consistent.

## 0.1.0-b21 (2025-04-15)

### Added

- `Composite` structure family to enable direct access to table columns in a single namespace.
- Added a `parent` property to BaseClass that returns a client pointing to the parent node
- New CLI flag `tiled --version` shows the current version and exits.

### Changed

- Adjust arguments of `print_admin_api_key_if_generated` and rename `print_server_info`
- Allow `SQLAdapter.append_partition` to accept `pyarrow.Table` as its argument
- Fix streaming serialization of tables keeping the dtypes of individual columns

### Maintenance

- Extract API key handling
- Extract scope fetching and checking
- Refactor router construction
- Adjust environment loading
  - This is a breaking change if setting `TILED_SERVER_SECRET_KEYS` or
    `TILED_ALLOW_ORIGINS`. `TILED_SERVER_SECRET_KEYS` is now
    `TILED_SECRET_KEYS` and these fields now require passing a json
    list e.g. ``TILED_SECRET_KEYS='["one", "two"]'``
- More type hinting
- Refactor authentication router construction
- Set minimum version of FastAPI required.

## 0.1.0-b20 (2025-03-07)

### Added

- `tiled.server.SimpleTiledServer` can be used for tutorials or development.
  It launches a tiled server on a background thread with basic security.

### Changed

- Added an hdf5plugin import to handle reading lzf-compressed data from Dectris Eiger HDF5 files.
- Removed no-op `?include_data_sources=false` (which is the default) from some
  requests issued by the Python client.
- Added a try-except statement to gracefully skip over broken external links in HDF5 files.

### Maintenance

- Remove a redundant dependency declaration.

## 0.1.0-b19 (2025-02-19)

### Maintenance

- Run authentication tests againts PostgreSQL as well as SQLite.
- Tighten up handling of `time_created` and `time_updated` in authentication
  database.
- New authentication database migration fixes error in migration in previous release.

## 0.1.0-b18 (2025-02-18)

### Added

- Added `SQLAdapter` which can save and interact with table structured data in
  `sqlite` , `postgresql` and `duckdb` databases using `arrow-adbc` API calls.
- Coverage status shows the missing uncovered lines now.
- Added few more tests to `SQLAdapter`.

### Changed

- Removed pydantic-based definitions of structures, which had duplicated
  the dataclass-based defintions in order to work around a pydantic bug
  which has since been resolved. All modules named `tiled.server.pydantic_*`
  have been removed. These were used internally by the server and should
  not affect user code.
- Publish Container image and Helm chart only during a tagged release.
- Stop warning when `data_sources()` are fetched after the item was already
  fetched. (Too noisy.)
- In Tiled's authentication database, when PostgreSQL is used, all datetimes
  are stored explicitly localized to UTC. This requires a database migration
  to update existing rows.

## 0.1.0-b17 (2025-01-29)

### Changed

- Refactor and standardize Adapter API: implement from_uris and from_catalog
  classmethods for instantiation from files and registered Tiled nodes, respectively.
- Refactor CSVAdapter to allow pd.read_csv kwargs
- Removed `tiled.adapters.zarr.read_zarr` utility function.
- Server declares authentication provider modes are `external` or `internal`. The
  latter was renamed from `password`. Client accepts either `internal` or `password`
  for backward-compatibility with older servers.
- Make context switch to HTTPS URI, if available, upon creation

### Added

- Added `.get` methods on TableAdapter and ParquetDatasetAdapter
- Ability to read string-valued columns of data frames as arrays

### Fixed

- Do not attempt to use auth tokens if the server declares no authentication
  providers.
- Prevent "incognito mode" (remember_me=False) from failing after a previous
  login session has since been logged out (no token files)

### Maintenance

- Make dependencies shared by client and server into core dependencies.
- Use schemas for describing server configuration on the client side too.
- Refactored Authentication providers to make use of inheritance, adjusted
  mode in the `AboutAuthenticationProvider` schema to be `internal`|`external`.
  Python clients older than v0.1.0b17 will be sent `password` for back-compat.
- Improved type hinting and efficiency of caching singleton values

## 0.1.0-b16 (2025-01-23)

### Maintenance

- Update GitHub Actions `upload-artifact` and `download-artifact`.

## 0.1.0-b15 (2025-01-23)

### Maintenance

- Adjust for backward-incompatible change in dependency Starlette 0.45.0.

## 0.1.0-b14 (2025-01-21)

### Changed

- Updated OIDC Authenticator configuration to expect `well_known_uri` and
  `audience` and to no longer expect `token_uri`, `authorization_endpoint` and
  `public_keys`, which can be fetched at initialization (server startup) time.
  See examples `example_configs/orcid_auth.yml`,
  `example_configs/google_auth.yml`, and `example_configs/simple_oidc`.

### Maintenance

- Addressed DeprecationWarnings from Python and dependencies
- Update AccessPolicy Docs to match new filter arguments
- Refactored intialization of dask DataFrame to be compatible with dask 2025.1

## v0.1.0-b13 (2025-01-09)

### Added

- `docker-compose.yml` now uses the healthcheck endpoint `/healthz`
- In client, support specifying API key expiration time as string with
  units, like ``"7d"` or `"10m"`.
- Fix bug where access policies were not applied to child nodes during request
- Add metadata-based access control to SimpleAccessPolicy
- Add example test of metadata-based allowed_scopes which requires the path to the target node
- Added Helm chart with deployable default configuration

### Fixed

- Bug in Python client resulted in error when accessing data sources on a
  just-created object.
- Fix bug where access policies were not applied to child nodes during request

### Changed

- The argument `prompt_for_reauthentication` is now ignored and warns.
  Tiled will never prompt for reauthentication after the client is constructed;
  if a session expires or is revoked, it will raise `CannotRefreshAuthentication`.
- The arguments `username` and `password` have been removed from the client
  constructor functions. Tiled will always prompt for these interactively.
  See the Authentication How-to Guide for more information, including on
  how applications built on Tiled can customize this.
- The argument `remember_me` has been added to the client constructor
  functions and to `Context.authenticate` and its alias `Context.login`.
  This can be used to clear and avoid storing any tokens related to
  the session.
- Change access policy API to be async for filters and allowed_scopes
- Pinned zarr to `<3` because Zarr 3 is still working on adding support for
  certain features that we rely on from Zarr 2.


## v0.1.0b12 (2024-12-09)

### Added

- Add HTTP endpoint `PATCH /array/full/{path}` to enable updating and
  optionally _extending_ an existing array.
- Add associated Python client method `ArrayClient.patch`.
- Hook to authentication prompt to make password login available without TTY.

### Fixed

- Fix curl and httpie installation in docker image.
- Minor fix to api key docs to reflect correct CLI usage.
- Fix the construction of urls by passing query parameters as kwargs,
  adapting to a behavior change in httpx v0.28.0.

### Changed

- Switch from appdirs to platformdirs.

## v0.1.0b11 (2024-11-14)

### Added

- Add adapters for reading back assets with the image/jpeg and
  multipart/related;type=image/jpeg mimetypes.
- Automatic reshaping of tiff data by the adapter to account for
  extra/missing singleton dimension
- Add a check for the `openpyxcl` module when importing excel serializer.

### Changed

- Drop support for Python 3.8, which is reached end of life
  upstream on 7 October 2024.
- Do not require SQL database URIs to specify a "driver" (Python
  library to be used for connecting).

### Fixed

- A regression in the container broke support for `tiled register ...` and
  `tiled serve directory ...`. When these became client-side operations, the
  container needed to add the client-side dependencies to support them.

## v0.1.0b10 (2024-10-11)

- Add kwarg to client logout to auto-clear default identity.
- Do not automatically enter username if default identity is used.
- Add API route and Python client method enabling admins to
  reokve API keys belonging to any user or service.

## v0.1.0b9 (2024-09-19)

### Added

- Added support for explicit units in numpy datetime64 dtypes.

### Fixed

- Follow-up fix to compatibility with Starlette v0.38.0
- Adapt to change in dask public API in dask 2024.9.0.

## v0.1.0b8 (2024-09-06)

### Fixed

- Compatibility with a change in Starlette v0.38.0

## v0.1.0b7 (2024-08-20)

### Added

- Add method to `TableAdapter` which accepts a Python dictionary.
- Added an `Arrow` adapter which supports reading/writing arrow tables via `RecordBatchFileReader`/`RecordBatchFileWriter`.

### Changed

- Make `tiled.client` accept a Python dictionary when fed to `write_dataframe()`.
- The `generated_minimal` example no longer requires pandas and instead uses a Python dict.
- Remove unused pytest-warning ignores from `test_writing.py`.
- Rename argument in `hdf5_lookup` function from `path` to `dataset` to reflect change in `ophyd_async`

## v0.1.0b6 (2024-07-17)

### Added

- A `/healthz` endpoint, for use by orchestration infrastructure

### Fixed

- A bug in `Context.__getstate__` caused picking to fail if applied twice.

## v0.1.0b5 (2024-06-27)

### Added
- Support partial download of an asset using the
  [HTTP `Range` Header](https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/Range).

### Fixed
- When authenticated as a Service Principal, display the SP's uuid in
  the client Context repr.
- The dependency `json-merge-patch`, introduced in v0.1.0b4, was missing from
  some pip selectors.

## v0.1.0b4 (2024-06-18)

### Changed

- Minor implementation changes were necessary to make Tiled compatible with
  Numpy 2.0.
- For improved security, the server-side array slicing function has been
  refactored to avoid using `eval()`. To be clear: there were no known
  exploitable vulnerabilities in the `eval()` approach. The input was validated
  against a regular expression before being passed to `eval()`. However,
  avoiding `eval()` altogether is better practice for defense-in-depth against
  potential code injection attacks due to current or future bugs in Tiled or
  its upstream dependencies.

## v0.1.0b3 (2024-06-04)

### Added

- Added a new HTTP endpoint, `PATCH /api/v1/metadata/{path}` supporting modifying
  existing metadata using a `application/json-patch+json` or a
  `application/merge-patch+json` patch.
- Added client-side methods for replacing, updating (similar to `dict.update()`),
  and patching metadata.

### Fixed

- Fixed regression introduced in the previous release (v0.1.0b1) where exceptions
  raised in the server sent _no_ response instead of properly sending a 500
  response. (This presents in the client as, "Server disconnected without
  sending a response.") A test now protects against this class of regression.

## v0.1.0b2 (2024-05-28)

### Changed

- Customized default logging configuration to include correlation ID and username
  of authenticated user.
- Added `--log-timestamps` CLI flag to `tiled serve ...` to opt in to including
  timestamp prefix in log messages.

## v0.1.0b1 (2024-05-25)

### Added
- Support for `FullText` search on SQLite-backed catalogs

### Fixed

- Updated `BaseClient.formats` to use the `dict` structure for specs.
- The `tiled serve directory --watch` function was not compatible with recent `anyio`

## v0.1.0a122 (23 May 2024)

### Fixed

- A dependency on `fastapi` was introduced in `tiled.adapters`. This has been
  removed.

## v0.1.0a121 (21 May 2024)

### Added

- The `tiled serve ...` CLI commands now accept a `--log-config` option,
  pointing to a custom uvicorn logging configuration file. An example
  file was added to the repository root, `example_log_config.yml`.
- Added `tiled.adapters.protocols` which will provide possibility for user to
  implement their custom adapters in a way that satisfies mypy.
- Added `tiled.client.smoke` with a utility for walking a node and ensuring
  that the data in it can be read.
- Added `tiled.client.sync` with a utility for copying nodes between two
  Tiled instances.
- Show authentication state in `Context` repr.

### Changed

- SQLite-backed catalogs now employ connection pooling. This results in a
  significant speed-up and avoids frequently re-opening the SQLite file.
- Metadata returned from the use of the `select_metadata` is now a one-item
  dictionary with 'selected' as the key, to match default type/behavior.
- The method `BaseClient.data_sources()` returns dataclass objects instead of
  raw dict objects.
- `tiled.client.sync` has conflict handling, with initial options of 'error'
  (default), 'warn', and 'skip'

### Fixed

- Propagate setting `include_data_sources` into child nodes.
- Populate attributes in member data variables and coordinates of xarray Datasets.
- Update dependencies.
- Fix behavior of queries `In` and `NotIn` when passed an empty list of values.

## v0.1.0a120 (25 April 2024)

### Fixed

- The `content-encoding` `blosc` was recently upgraded from Blosc to Blosc2.
  The `content-encoding` has been renamed to `blosc2` to avoid version
  confusion between different versions of Tiled servers and clients.

## v0.1.0a119 (24 April 2024)

### Fixed

- Metric-reporting had an error when `compress` timing was recorded but
  `content-encoding` header was unset.

## v0.1.0a118 (23 April 2024)

### Added

- Python 3.12 support
- Added `tiled.adapters.resource_cache` for caching file handles between
  requests.

### Removed

- Removed object cache from the codebase. If `object_cache` is included in
  the server configuration file, a warning is raised that this configuration
  has no effected.

### Fixed

- The configuration setting `tiled_admins` did not work in practice. If a user
  in the list was already an admin (such as, after a server restart) an error
  was raised on startup.
- The table creation statements for PostgreSQL were not committed. (This may
  have been a regression due to a change in SQLAlchemy defaults.)
- Tolerate HTTP responses that are missing a `x-tiled-request-id` header, such
  as when a proxy server responds with an error.
- Use `httpx` status code sentinels (instead of `starlette` ones) for typing
  client-side status codes.

### Changed

- Removed upper bound version pin on `dask`.
- Switched from `blosc` to `blosc2`.
- Made client objects dask-serializable
- Added support for registering multiple Assets with a DataSource in an update


### Other

- Usage of deprecated Pydantic 2.x APIs was updated.
- Specify a `fallback-version`, `0.0.0`, to be used when the version-detection
  code cannot run.

## v0.1.0a117 (28 March 2024)

### Added

- Support for specifying the format that uploaded data will be stored in.
- Support for storing uploaded tabular data in CSV format.
- A new HTTP endpoint, `PATCH /api/v1/table/partition/{path}`
  supporting appending rows to a tabular dataset.
- A new method `DataFrameClient.append_partition`.
- Support for registering Groups and Datasets _within_ an HDF5 file
- Tiled version is logged by server at startup.

### Fixed

- Critical regression that broke `tiled serve directory ...` CLI.

### Other

 - Updated the pydantic version in the pyproject.toml. Now the allowed versions are >2.0.0 - <3.0.0 .
 - Changes to prepare for upcoming numpy 2.0 release
 - Changes to address deprecations in FastAPI
- Require `duckdb !=1.4.0` instead of `duckdb <1.4.0`.
- `SQLAdapter.read` and `SQLAdapter.read_partition` return rows in the
  order they were appended on DuckDB and SQLite.
