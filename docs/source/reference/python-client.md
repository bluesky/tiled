# Python Client

## Constructors

These are functions for constructing a client object.

```{eval-rst}
.. autosummary::
   :toctree: generated

   tiled.client.from_profile
   tiled.client.from_uri
   tiled.client.simple
```

## Client Container

The Container interface extends the ``collections.abc.Mapping`` (i.e. read-only
dict) interface, so it supports these standard "magic methods":

* `__getitem__` (lookup by key with `[]`)
* `__iter__` (iteration, use in for-loops for example)
* `__len__` (has a length, can be passed to `len`)

as well as:

```{eval-rst}
.. autosummary::
   :toctree: generated

   tiled.client.container.Container.get
   tiled.client.container.Container.keys
   tiled.client.container.Container.items
   tiled.client.container.Container.values
```

The views returned by `.keys()`, `.items()`, and `.values()`
support efficient random access---e.g.

```py
c.values()[3]
c.values()[-1]
c.values()[:3]
```

and several convenience methods:


```{eval-rst}
.. autosummary::
   :toctree: generated

   tiled.iterviews.ValuesView.first
   tiled.iterviews.ValuesView.last
   tiled.iterviews.ValuesView.head
   tiled.iterviews.ValuesView.tail
```

as well as a method for controlling the "page size" in which results will be
batched across requests, which affects performance.

```{eval-rst}
.. autosummary::
   :toctree: generated

   tiled.iterviews.ValuesView.page_size
```

Likewise for `.keys()` and `.items()`.

Beyond the Mapping interface, Container adds the following attributes

```{eval-rst}
.. autosummary::
   :toctree: generated

   tiled.client.container.Container.metadata
   tiled.client.container.Container.sorting
   tiled.client.container.Container.uri
   tiled.client.container.Container.specs
```

It adds these methods, which return a new Container instance.

```{eval-rst}
.. autosummary::
   :toctree: generated

   tiled.client.container.Container.search
   tiled.client.container.Container.sort
```

This method searches all descendants, at any depth, and returns a
{py:class}`~tiled.client.container.DeepSearchResults` mapping rather than a
Container.

```{eval-rst}
.. autosummary::
   :toctree: generated

   tiled.client.container.Container.search_deep
   tiled.client.container.DeepSearchResults
```

It adds this method, which returns the unique metadata keys,
structure_families, and specs of its children along with their counts.

```{eval-rst}
.. autosummary::
   :toctree: generated

   tiled.client.container.Container.distinct
```

And, finally, there are convenience methods for writing:


```{eval-rst}
.. autosummary::
   :toctree: generated

   tiled.client.container.Container.create_container
   tiled.client.container.Container.write_array
   tiled.client.container.Container.write_awkward
   tiled.client.container.Container.write_table
   tiled.client.container.Container.write_sparse
```

and a low-level method for creating a new node to write into:


```{eval-rst}
.. autosummary::
   :toctree: generated

   tiled.client.container.Container.new
```

There is also a method for registering externally-managed files (which stay
where they are, in their original format) as datasets served by Tiled:


```{eval-rst}
.. autosummary::
   :toctree: generated

   tiled.client.container.Container.register
```

## Structure Clients

For each *structure family* ("array", "table", etc.) there is a client
object that understand how to request and decode chunks/partitions of data
for this structure.

In fact, there can be *more than one* client for a given structure family.
Tiled currently includes two clients for each structure family:

* A client that reads the data into dask-backed objects (dask array, dask
  DataFrame, xarray objects backed by dask arrays)
* A client that reads the data into in-memory structures (numpy array, pandas
  DataFrame, xarray objects backed by numpy arrays)


### Base

```{eval-rst}
.. autosummary::
   :toctree: generated

   tiled.client.base.BaseClient
   tiled.client.base.BaseClient.formats
   tiled.client.base.BaseClient.metadata
   tiled.client.base.BaseClient.metadata_copy
   tiled.client.base.BaseClient.replace_metadata
   tiled.client.base.BaseClient.update_metadata
   tiled.client.base.BaseClient.patch_metadata
   tiled.client.base.BaseClient.build_metadata_patches
   tiled.client.base.BaseClient.uri
   tiled.client.base.BaseClient.structure_family
   tiled.client.base.BaseClient.item
   tiled.client.base.BaseClient.login
   tiled.client.base.BaseClient.logout
   tiled.client.base.BaseClient.new_variation
   tiled.client.base.BaseClient.specs
   tiled.client.base.BaseClient.structure
```


### Array

```{eval-rst}
.. autosummary::
   :toctree: generated

   tiled.client.array.DaskArrayClient
   tiled.client.array.DaskArrayClient.read_block
   tiled.client.array.DaskArrayClient.read
   tiled.client.array.DaskArrayClient.export
   tiled.client.array.DaskArrayClient.write
   tiled.client.array.DaskArrayClient.write_block
   tiled.client.array.DaskArrayClient.patch
```

```{eval-rst}
.. autosummary::
   :toctree: generated

   tiled.client.array.ArrayClient
   tiled.client.array.ArrayClient.read_block
   tiled.client.array.ArrayClient.read
   tiled.client.array.ArrayClient.export
   tiled.client.array.ArrayClient.write
   tiled.client.array.ArrayClient.write_block
```

### Awkward

```{eval-rst}
.. autosummary::
   :toctree: generated

   tiled.client.awkward.AwkwardClient
   tiled.client.awkward.AwkwardClient.read
   tiled.client.awkward.AwkwardClient.write
   tiled.client.awkward.AwkwardClient.export
```

```{eval-rst}
.. autosummary::
   :toctree: generated

   tiled.client.array.ArrayClient
   tiled.client.array.ArrayClient.read_block
   tiled.client.array.ArrayClient.read
   tiled.client.array.DaskArrayClient.export
```

### Ragged

```{eval-rst}
.. autosummary::
   :toctree: generated

   tiled.client.ragged.RaggedClient
   tiled.client.ragged.RaggedClient.read
   tiled.client.ragged.RaggedClient.write
   tiled.client.ragged.RaggedClient.export
```

### Sparse Array

```{eval-rst}
.. autosummary::
   :toctree: generated

   tiled.client.sparse.SparseClient
   tiled.client.sparse.SparseClient.read
   tiled.client.sparse.SparseClient.export
   tiled.client.sparse.SparseClient.write
   tiled.client.sparse.SparseClient.write_block
```

### DataFrame

```{eval-rst}
.. autosummary::
   :toctree: generated

   tiled.client.dataframe.DaskDataFrameClient
   tiled.client.dataframe.DaskDataFrameClient.read_partition
   tiled.client.dataframe.DaskDataFrameClient.read
   tiled.client.dataframe.DaskDataFrameClient.export
   tiled.client.dataframe.DaskDataFrameClient.write
   tiled.client.dataframe.DaskDataFrameClient.write_partition
```

```{eval-rst}
.. autosummary::
   :toctree: generated

   tiled.client.dataframe.DataFrameClient
   tiled.client.dataframe.DataFrameClient.read_partition
   tiled.client.dataframe.DataFrameClient.read
   tiled.client.dataframe.DataFrameClient.export
   tiled.client.dataframe.DataFrameClient.write
   tiled.client.dataframe.DataFrameClient.write_partition
```

### Xarray Dataset

```{eval-rst}
.. autosummary::
   :toctree: generated

   tiled.client.xarray.DaskDatasetClient
   tiled.client.xarray.DaskDatasetClient.read
```

```{eval-rst}
.. autosummary::
   :toctree: generated

   tiled.client.xarray.DatasetClient
   tiled.client.xarray.DatasetClient.read
```

(context-ref)=
## Context

```{eval-rst}
.. autosummary::
   :toctree: generated

   tiled.client.context.Context
   tiled.client.context.Context.from_any_uri
   tiled.client.context.Context.from_app
   tiled.client.context.Context.authenticate
   tiled.client.context.Context.cache
   tiled.client.context.Context.force_auth_refresh
   tiled.client.context.Context.login
   tiled.client.context.Context.logout
   tiled.client.context.Context.tokens
```

(client-http-response-cache-ref)=
## Cache

```{eval-rst}
.. autosummary::
   :toctree: generated

   tiled.client.cache.Cache
   tiled.client.cache.Cache.capacity
   tiled.client.cache.Cache.clear
   tiled.client.cache.Cache.close
   tiled.client.cache.Cache.count
   tiled.client.cache.Cache.delete
   tiled.client.cache.Cache.filepath
   tiled.client.cache.Cache.get
   tiled.client.cache.Cache.max_item_size
   tiled.client.cache.Cache.readonly
   tiled.client.cache.Cache.set
   tiled.client.cache.Cache.size
   tiled.client.cache.Cache.write_safe
```

## Sync


```{eval-rst}
.. autosummary::
   :toctree: generated

   tiled.client.sync.copy
```

## Asynchronous Client (Experimental)

See {doc}`../user-guide/async-client`.

```{eval-rst}
.. autosummary::
   :toctree: generated

   tiled.client.aio.from_uri
   tiled.client.aio.from_context
   tiled.client.aio.from_app
   tiled.client.aio.context.AsyncContext
   tiled.client.aio.context.AsyncContext.connect
   tiled.client.aio.context.AsyncContext.from_app
   tiled.client.aio.context.AsyncContext.send
   tiled.client.aio.context.AsyncContext.gather
   tiled.client.aio.context.AsyncContext.aclose
   tiled.client.aio.container.AsyncContainer
   tiled.client.aio.container.AsyncContainer.lookup
   tiled.client.aio.container.AsyncContainer.get
   tiled.client.aio.container.AsyncContainer.len
   tiled.client.aio.container.AsyncContainer.keys
   tiled.client.aio.container.AsyncContainer.values
   tiled.client.aio.container.AsyncContainer.items
   tiled.client.aio.container.AsyncContainer.search_deep
   tiled.client.aio.container.AsyncContainer.distinct
   tiled.client.aio.container.AsyncContainer.delete_contents
   tiled.client.aio.container.AsyncContainer.new
   tiled.client.aio.container.AsyncContainer.create_container
   tiled.client.aio.container.AsyncContainer.write_array
   tiled.client.aio.container.AsyncContainer.write_table
   tiled.client.aio.container.AsyncContainer.create_appendable_table
   tiled.client.aio.container.AsyncContainer.write_sparse
   tiled.client.aio.container.AsyncContainer.write_awkward
   tiled.client.aio.container.AsyncContainer.write_ragged
   tiled.client.aio.container.AsyncCompositeClient
   tiled.client.aio.container.AsyncDeepSearchResults
   tiled.client.aio.base.AsyncBaseClient
   tiled.client.aio.base.AsyncBaseClient.refresh
   tiled.client.aio.base.AsyncBaseClient.update_metadata
   tiled.client.aio.base.AsyncBaseClient.patch_metadata
   tiled.client.aio.base.AsyncBaseClient.replace_metadata
   tiled.client.aio.base.AsyncBaseClient.delete
   tiled.client.aio.array.AsyncArrayClient
   tiled.client.aio.array.AsyncArrayClient.read
   tiled.client.aio.array.AsyncArrayClient.write
   tiled.client.aio.array.AsyncArrayClient.patch
   tiled.client.aio.dataframe.AsyncDataFrameClient
   tiled.client.aio.dataframe.AsyncDataFrameClient.read
   tiled.client.aio.dataframe.AsyncDataFrameClient.read_partition
   tiled.client.aio.dataframe.AsyncDataFrameClient.write
   tiled.client.aio.dataframe.AsyncDataFrameClient.write_partition
   tiled.client.aio.dataframe.AsyncDataFrameClient.append_partition
   tiled.client.aio.sparse.AsyncSparseClient
   tiled.client.aio.awkward.AsyncAwkwardClient
   tiled.client.aio.ragged.AsyncRaggedClient
   tiled.client.aio.bytes.AsyncBytesClient
```
