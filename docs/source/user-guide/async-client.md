# Asynchronous Client (Experimental)

Tiled includes an asynchronous counterpart to its Python client, for use
inside `asyncio` applications: GUIs and TUIs that must not block the event
loop, services that talk to Tiled while serving their own requests, and
workflows that benefit from issuing many requests concurrently.

```{warning}
The async client is **experimental**. Its API may change without notice,
and its first version deliberately supports a subset of the synchronous
client's features (see {ref}`async-limitations` below).
```

## Connecting

Construction performs no I/O; connecting is explicit and awaited. Close the
connection by closing the client's context, most easily with `async with`:

```python
from tiled.client.aio import from_uri

client = await from_uri("https://tiled.example.com", api_key="...")
async with client.context:
    ...
```

Only API-key authentication is supported in this first version.

The URI may address the server, its API root, or a node, as for the
synchronous `from_uri`:

```python
client = await from_uri("https://tiled.example.com")  # the root node
client = await from_uri("https://tiled.example.com/api/v1/metadata/experiment/scan_042")
```

The API key is given as the `api_key` argument or in the query of the URI
(`...?api_key=...`); giving it both ways is an error. When it is given
neither way, the environment variable `TILED_API_KEY` is used, if it is set.
The key is sent in a header, never in the URI.

## Reading

The family clients mirror their synchronous counterparts, with coroutines in
place of blocking methods, returning in-memory structures (numpy arrays,
pandas DataFrames, and so on; there is no dask integration):

```python
# In place of client["experiment", "scan_042"]:
node = await client.lookup("experiment", "scan_042")
array = await node.read()
table = await (await client.lookup("tables", "results")).read(["a", "b"])
```

A read that is too large for one request (a large array, a multi-partition
table) is split into multiple requests and fetched *concurrently*, bounded
by the connection limit of the client's context. Independent operations can
be run concurrently with `asyncio.gather`. The context still caps the number
of requests in flight:

```python
import asyncio

nodes = await asyncio.gather(*(client.lookup(key) for key in keys))
arrays = await asyncio.gather(*(node.read() for node in nodes))
```

## Containers

`AsyncContainer` is *not* a `Mapping`, because the `[]`, `len()`, and iteration
protocols cannot await. Instead, use explicit coroutines and async iterators:

| Synchronous | Asynchronous |
|---|---|
| `container["a", "b"]` | `await container.lookup("a", "b")` |
| `container.get("a")` | `await container.get("a")` |
| `container.get(("a", "b"), default)` | `await container.get(("a", "b"), default)` |
| `len(container)` | `await container.len()` |
| `for key in container:` | `async for key in container:` |
| `container.keys()` / `.values()` / `.items()` | `async for ... in container.keys()` / `.values()` / `.items()` |

Searching and sorting are identical to the synchronous client (they build a
new client without any I/O):

```python
from tiled.queries import Key

results = container.search(Key("color") == "red").sort(("color", 1))
async for key, node in results.items():
    ...
deep = container.search_deep(Key("sample_id") == "abc123")
async for path, node in deep.items():
    ...
```

## Writing

The `write_*` methods mirror the synchronous client:

```python
node = await container.create_container("processed", metadata={"source": "beamline"})
array_client = await node.write_array(array, key="image", metadata={"exposure": 0.1})
table_client = await node.write_table(dataframe, key="results")
```

If an array is too large for one request, it is uploaded in chunks, concurrently.
A lazy array, such as a dask array, is accepted: each chunk is computed when
it is uploaded, on the event loop's thread. The chunks are computed one by
one, so a computation that they share is repeated for each; compute such an
array first. A dask dataframe is not accepted by `write_table`; compute it
into a pandas DataFrame first.

Metadata updates (`update_metadata`, `patch_metadata`, `replace_metadata`)
and deletion (`delete`, `delete_contents`) are coroutines with the same
signatures as their synchronous counterparts.

(async-limitations)=
## Known limitations of the async client

The following synchronous-client features are deliberately absent for now, but may be added in the future:

- authentication other than API keys (no interactive login, no OAuth flows);
- the HTTP response cache;
- dask integration (reads return in-memory structures) and the public
  block-wise access methods that exist to support dask;
- `export` / `raw_export`, and progress bars;
- metadata revisions;
- websocket subscriptions (streaming);
- pickling (an async client is bound to its event loop; reconnect in the
  target process instead);
- `register` (file-registration tooling);
- `from_profile`, and `parent` on a node;
- indexing a node (`array[1:3]`, `table["column"]`); use `read(...)`;
- connection options other than `api_key`, `timeout`, `verify` and
  `max_connections`.

Some things work differently:

- A composite node is presented by `AsyncCompositeClient` as the plain
  container of its parts. The columns of its tables are not listed as entries
  of their own, there is no `read()` that assembles the parts into one
  dataset, and new parts cannot be written into it. Its existing parts can be
  read, updated and deleted like any node.
- An xarray dataset is the plain container of its variables. There is no
  `read()` that assembles an `xarray.Dataset`.
- The `structure_clients` argument takes a mapping of client classes. The
  registry names of the synchronous client (`"numpy"`, `"dask"`) do not apply.
- `get` raises for an entry that exists but has no registered client class;
  it returns the default only for a missing entry.
- Table reads return the dtypes that pandas decodes from Arrow. The
  synchronous `read()` goes through dask, which converts strings to `string[pyarrow]`.
- `await container.len()` asks the server each time. The synchronous
  `len(container)` keeps the count for one second, because Python calls it
  implicitly (for example in `list(container)`).

## Concurrency

Every request that a client sends goes through its `AsyncContext`, which caps
the number of requests in flight (`max_connections`, an argument of
`from_uri`). The client's own fan-outs (split reads, multi-partition tables,
chunked uploads) use `AsyncContext.gather`. If one request of a fan-out
fails, the others are cancelled before the error is raised.

Use a context on one event loop only: it cannot move to another loop once it
has sent a request. An in-process app (`from_app`) has one lifespan: connect
one context per app.

Requests, responses and retries are reported to the `tiled.client` logger,
as for the synchronous client (see `tiled.client.show_logs`).

When the application records an OpenTelemetry trace, each request carries
its trace context, as with the synchronous client (see {doc}`tracing`).
This includes the requests of a fan-out.

## Registering a custom async client

Just as packages can register custom synchronous clients under the
`tiled.structure_client` entry-point group (see
{doc}`custom-clients`), async clients may be registered under
`tiled.structure_client_async`, keyed by spec name or structure family.
