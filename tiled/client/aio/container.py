"""EXPERIMENTAL: the asynchronous container client.

`AsyncContainer` mirrors `tiled.client.container.Container` over the same
protocol layer. It is not a `Mapping` -- dunder lookups cannot await -- so
the interface is explicit coroutines and async iterators:

>>> node = await container.lookup("x")     # instead of container["x"]
>>> node = await container.get("x")        # None if there is no "x"
>>> async for key in container: ...        # keys, like the sync client
>>> async for key, node in container.items(): ...
>>> await container.len()                  # instead of len(container)
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Iterable
from typing import Any, NoReturn

import httpx2 as httpx

from ...structures.core import StructureFamily
from ...structures.data_source import DataSource
from .._protocol.node import (
    CreateNodeRecipe,
    draft_request_delete_node,
    draft_request_lookup_node,
)
from .._protocol.search import ChildrenSearchBuilder
from ..container import CommonContainer, CommonDeepSearchResults
from ..utils import (
    ClientError,
    Specs,
    UnknownStructureFamily,
    client_for_item,
    collapse_key_segments,
    should_retry,
)
from .base import AsyncBaseClient
from .context import retry_context


def _check_page_size(page_size: int | None) -> None:
    "Reject a page size that would never reach the end of a listing."
    if page_size is not None and page_size < 1:
        raise ValueError(f"page_size must be at least 1, not {page_size}")


class AsyncContainer(CommonContainer, AsyncBaseClient):
    """An async client for a container: look up, list, search, and create nodes.

    The async counterpart of `tiled.client.container.Container`. It is not a
    `Mapping`; see the module docstring for the equivalents of `[]`, `len()`
    and iteration.
    """

    def __repr__(self) -> str:
        path = "/".join(self.item["attributes"]["ancestors"] + [self.item["id"] or ""])
        return f"<{type(self).__name__} {path}>"

    def _inlined_contents(self) -> dict[str, Any] | None:
        """The entries that the server sent in-line with this node, if any.

        The server may send a container's contents in-line, with the
        implication that they are not expected to be dynamic. This is how
        an xarray dataset is navigated without a request per variable.
        """
        contents: dict[str, Any] | None = self.item["attributes"]["structure"][
            "contents"
        ]
        return contents

    async def len(self) -> int:
        "The number of entries, honoring any active queries."
        # Inlined contents are not filtered, so they count only without queries.
        if (contents := self._inlined_contents()) and not self._queries:
            return len(contents)
        if (length := self._length_from_cache()) is not None:
            return length
        builder = self._children_search_builder
        content = (await self.context.send(builder.draft_request_count())).json()
        return self._cache_length(builder.parse_response_count(content))

    async def __aiter__(self) -> AsyncIterator[str]:
        async for key in self.keys():
            yield key

    async def _iter_search_pages(
        self, keys_only: bool, page_size: int | None = None
    ) -> AsyncIterator[list[tuple[str, dict[str, Any]]]]:
        """Iterate over the pages of entries that match the active queries.

        Each page is a list of (key, item) pairs. Inlined contents, when they
        can serve, are one page that costs no request.
        """
        contents = self._inlined_contents()
        if contents is not None and (
            ChildrenSearchBuilder.may_serve_from_inlined_contents(
                contents, self._queries, self.sorting
            )
        ):
            yield list(contents.items())
            return
        _check_page_size(page_size)
        builder = self._children_search_builder
        next_page_url = builder.first_page_link(0, page_size)
        while next_page_url is not None:
            draft = builder.draft_request_read_page(
                next_page_url,
                keys_only=keys_only,
                include_data_sources=not keys_only and self._include_data_sources,
            )
            content = (await self.context.send(draft)).json()
            self._cache_length(builder.parse_response_count(content))
            yield [(item["id"], item) for item in content["data"]]
            next_page_url = content["links"]["next"]

    async def keys(self, page_size: int | None = None) -> AsyncIterator[str]:
        "Iterate over the entry keys, in pages."
        async for page in self._iter_search_pages(keys_only=True, page_size=page_size):
            for key, _item in page:
                yield key

    async def items(
        self, page_size: int | None = None
    ) -> AsyncIterator[tuple[str, Any]]:
        "Iterate over (key, client) pairs, in pages."
        async for page in self._iter_search_pages(keys_only=False, page_size=page_size):
            for key, item in page:
                yield (
                    key,
                    client_for_item(
                        self.context,
                        self.structure_clients,
                        item,
                        include_data_sources=self._include_data_sources,
                    ),
                )

    async def values(self, page_size: int | None = None) -> AsyncIterator[Any]:
        "Iterate over the entry clients, in pages."
        async for _key, value in self.items(page_size=page_size):
            yield value

    async def get(self, key: str | tuple[str, ...], default: Any = None) -> Any:
        """Fetch the client for one (possibly nested) entry, or `default`.

        `key` is one key or a tuple of keys, as for the synchronous
        `Container.get`: `await c.get(("a", "b"))` and `await c.get("a/b")`
        are equivalent to `await c.lookup("a", "b")`.
        """
        keys = key if isinstance(key, tuple) else (key,)
        try:
            return await self.lookup(*keys)
        except UnknownStructureFamily:
            # The entry exists, but no client is registered for it. That is
            # not a missing key, although the exception is a `KeyError`.
            raise
        except KeyError:
            return default

    async def _fetch_item(
        self, self_link: str, key_segments: tuple[str, ...]
    ) -> dict[str, Any]:
        """Fetch the item that describes the entry at a path below a node.

        Raises KeyError if no such entry exists.
        """
        draft = draft_request_lookup_node(
            self_link, key_segments, include_data_sources=self._include_data_sources
        )
        try:
            content = (await self.context.send(draft)).json()
        except ClientError as err:
            if err.response.status_code == httpx.codes.NOT_FOUND:
                err_arg = key_segments if len(key_segments) > 1 else key_segments[0]
                raise KeyError(err_arg) from None
            raise
        item: dict[str, Any] = content["data"]
        return item

    async def lookup(self, *keys: str) -> Any:
        """Fetch the client for one (possibly nested) entry.

        Each key may itself contain slashes: `await c.lookup("a/b", "c")` is
        equivalent to `await c.lookup("a", "b", "c")`. Raises KeyError if no
        such entry exists. The async counterpart of the synchronous
        `Container.__getitem__`.
        """
        for key in keys:
            if not isinstance(key, str):
                raise TypeError("Containers can only be looked up by strings")
        key_segments = collapse_key_segments(keys)
        head, tail = key_segments[0], key_segments[1:]
        if self._queries:
            # The first key must be among the search results of this node,
            # so its lookup is itself a search.
            draft = self._children_search_builder.draft_request_lookup_key(
                head, include_data_sources=self._include_data_sources
            )
            content = (await self.context.send(draft)).json()
            data = content["data"]
            if not data:
                raise KeyError(head)
            assert len(data) == 1, (
                "The key lookup query must never return more than one result."
            )
            (item,) = data
        elif (item := (self._inlined_contents() or {}).get(head)) is None:
            # There are no queries, and the first key is not inlined. Fetch
            # the whole path in one request, without information about the
            # intermediate parents.
            item = await self._fetch_item(self.item["links"]["self"], key_segments)
            tail = ()
        if tail:
            # The first key is resolved. The rest is a plain path below it.
            item = await self._fetch_item(item["links"]["self"], tail)
        return client_for_item(
            self.context,
            self.structure_clients,
            item,
            include_data_sources=self._include_data_sources,
        )

    def search_deep(
        self, *queries: Any, max_depth: int | None = None
    ) -> AsyncDeepSearchResults:
        """
        Search all descendants of this container (at any depth), not just
        direct children.

        Returns an `AsyncDeepSearchResults`; see the synchronous
        `Container.search_deep` for semantics and examples.
        """
        if not queries:
            raise TypeError("search_deep() requires at least one query")
        if "search_deep" not in self.item["links"]:
            raise NotImplementedError("This server does not support deep search.")
        return AsyncDeepSearchResults(
            context=self.context,
            link=self.item["links"]["search_deep"],
            structure_clients=self.structure_clients,
            queries=queries,
            max_depth=max_depth,
            include_data_sources=self._include_data_sources,
            # The server reports `ancestors` relative to the true root, like
            # every other endpoint; strip this container's own path so that
            # result keys stay relative to the container that `search_deep`
            # was called on.
            root_path_parts=[part for part in self.path_parts if part],
        )

    async def distinct(
        self,
        *metadata_keys: str,
        structure_families: bool = False,
        specs: bool = False,
        counts: bool = False,
    ) -> dict[str, Any]:
        """
        Get the unique values and optionally counts of metadata_keys,
        structure_families, and specs in this container's entries.

        See the synchronous `Container.distinct` for examples.
        """
        draft = self._children_search_builder.draft_request_read_distinct(
            self.item["links"]["self"],
            metadata_keys,
            structure_families,
            specs,
            counts,
        )
        distinct: dict[str, Any] = (await self.context.send(draft)).json()
        return distinct

    async def delete_contents(
        self,
        keys: str | Iterable[str] | None = None,
        recursive: bool = False,
        external_only: bool = True,
    ) -> AsyncContainer:
        """Delete the contents of this container.

        See the synchronous `Container.delete_contents` for parameters.
        """
        self._cached_len = None
        if keys is None:
            keys = [key async for key in self.keys()]
        keys = [keys] if isinstance(keys, str) else keys
        try:
            for key in set(keys):
                draft = draft_request_delete_node(
                    self.uri, key, recursive=recursive, external_only=external_only
                )
                await self.context.send(draft)
        finally:
            # A `len()` that overlapped the deletions may have cached a count
            # from before they took effect.
            self._cached_len = None
        return self

    async def new(
        self,
        structure_family: StructureFamily | str,
        data_sources: list[DataSource[Any]],
        *,
        key: str | None = None,
        metadata: dict[str, Any] | None = None,
        specs: Specs = None,
        access_tags: list[str] | None = None,
    ) -> Any:
        """Create a new node within this container.

        This is a low-level method. See high-level convenience methods listed below.

        See Also
        --------
        write_array
        create_container
        """
        self._cached_len = None
        create_recipe = CreateNodeRecipe.for_new_node(
            self.uri,
            self.path_parts,
            structure_family,
            data_sources,
            key=key,
            metadata=metadata,
            specs=specs,
            access_tags=access_tags,
            library_version=self.context.server_info.library_version,
        )

        # All failure semantics live in the recipe's predicates; this loop is
        # purely mechanical: send, consult, act, re-raise. Its one piece of
        # state, `may_have_reached_server`, only ever turns True. The draft is
        # single-attempt (`RetryPolicy.NONE`): the create flow owns its
        # retries, tracking state across attempts.
        may_have_reached_server = False
        try:
            async for attempt in retry_context(should_retry):
                with attempt:
                    try:
                        content = (await self.context.send(create_recipe.draft)).json()
                    except Exception as exc:
                        if create_recipe.should_try_adopt(exc, may_have_reached_server):
                            existing = await self._adopt_after_retried_create_conflict(
                                create_recipe
                            )
                            if existing is not None:
                                return existing
                        may_have_reached_server = (
                            may_have_reached_server
                            or create_recipe.request_may_have_reached_server(exc)
                        )
                        raise
        finally:
            # A `len()` that overlapped the create may have cached the count
            # from before the node existed.
            self._cached_len = None

        item = create_recipe.merge(content)
        return client_for_item(
            self.context,
            self.structure_clients,
            item,
            structure=item["attributes"]["structure"],
            include_data_sources=self._include_data_sources,
        )

    async def _adopt_after_retried_create_conflict(
        self, create_recipe: CreateNodeRecipe
    ) -> Any:
        """Fetch and return an existing node after a retried create hit 409 Conflict.

        The async counterpart of the synchronous
        `Container._adopt_after_retried_create_conflict`; see its docstring
        for the adoption conditions and trade-offs.
        """
        try:
            existing = await self.lookup(create_recipe.key)
        except Exception:
            existing = None
        return self._adopt_if_matching(create_recipe, existing)

    async def create_container(
        self,
        key: str | None = None,
        *,
        metadata: dict[str, Any] | None = None,
        specs: Specs = None,
        access_tags: list[str] | None = None,
    ) -> Any:
        """Create a new, empty container.

        See the synchronous `Container.create_container` for details.
        """
        return await self.new(
            StructureFamily.container,
            [],
            key=key,
            metadata=metadata,
            specs=specs,
            access_tags=access_tags,
        )

    async def write_array(
        self,
        array: Any,
        *,
        key: str | None = None,
        metadata: dict[str, Any] | None = None,
        dims: tuple[str, ...] | None = None,
        specs: Specs = None,
        access_tags: list[str] | None = None,
    ) -> Any:
        """
        EXPERIMENTAL: Write an array.

        See the synchronous `Container.write_array` for details. An array too
        large for one request is written in chunks, concurrently (bounded by
        the context's connection limit). A lazy array (e.g. a dask array) is
        accepted: each chunk is computed when it is uploaded, on the event
        loop's thread. The chunks are computed one by one, so a computation
        that they share is repeated for each; compute such an array first.
        """
        import numpy

        from ...ndslice import NDBlock
        from .._protocol.array import data_source_from_array

        if not (hasattr(array, "shape") and hasattr(array, "dtype")):
            # This does not implement enough of the array-like interface.
            # Coerce to numpy.
            array = numpy.asarray(array)

        data_source = data_source_from_array(
            array, dims, self._SUGGESTED_MAX_UPLOAD_SIZE
        )
        client = await self.new(
            StructureFamily.array,
            [data_source],
            key=key,
            metadata=metadata,
            specs=specs,
            access_tags=access_tags,
        )
        chunks = data_source.structure.chunks
        chunked = any(len(dim) > 1 for dim in chunks)
        if not chunked:
            await client.write(array)
        else:
            # Fan out one write per chunk. Each chunk is encoded only when
            # its upload starts; see `AsyncContext.gather`.
            await self.context.gather(
                client._write_block(
                    array[NDBlock(*block).slice_from_chunks(chunks)], block
                )
                for block in NDBlock(...).chunk_indices(chunks)
            )
        return client

    async def write_awkward(
        self,
        array: Any,
        *,
        key: str | None = None,
        metadata: dict[str, Any] | None = None,
        dims: tuple[str, ...] | None = None,
        specs: Specs = None,
        access_tags: list[str] | None = None,
    ) -> Any:
        """
        Write an AwkwardArray.

        See the synchronous `Container.write_awkward` for parameters.
        """
        import awkward

        from ...structures.awkward import AwkwardStructure

        packed = awkward.to_packed(array)
        form, length, container = awkward.to_buffers(packed)
        structure = AwkwardStructure(length=length, form=form.to_dict())
        client = await self.new(
            StructureFamily.awkward,
            [DataSource(structure=structure, structure_family=StructureFamily.awkward)],
            key=key,
            metadata=metadata,
            specs=specs,
            access_tags=access_tags,
        )
        await client.write(container)
        return client

    async def write_sparse(
        self,
        coords: Any,
        data: Any,
        shape: tuple[int, ...],
        *,
        key: str | None = None,
        metadata: dict[str, Any] | None = None,
        dims: tuple[str, ...] | None = None,
        specs: Specs = None,
        access_tags: list[str] | None = None,
    ) -> Any:
        """
        EXPERIMENTAL: Write a sparse array (a single-chunk COO array).

        See the synchronous `Container.write_sparse` for parameters and
        examples.
        """
        # Deferred import: `_protocol.sparse` imports numpy and sparse at module scope.
        from .._protocol.sparse import data_source_from_coo

        client = await self.new(
            StructureFamily.sparse,
            [data_source_from_coo(coords, data, shape, dims)],
            key=key,
            metadata=metadata,
            specs=specs,
            access_tags=access_tags,
        )
        await client.write(coords, data)
        return client

    async def write_ragged(
        self,
        array: Any,
        *,
        key: str | None = None,
        metadata: dict[str, Any] | None = None,
        dims: tuple[str, ...] | None = None,
        specs: Specs = None,
        access_tags: list[str] | None = None,
        max_partition_bytes: int | None = None,
        appendable: bool = True,
    ) -> Any:
        """Write a ragged array.

        See the synchronous `Container.write_ragged` for parameters. An array
        too large for one request is written in blocks -- sequentially, as
        ragged storage is designed for a single producer per dataset.
        """
        if not appendable:
            raise NotImplementedError("appendable=False is not yet implemented")

        import numpy

        from ...structures.ragged import make_ragged_array
        from .._protocol.ragged import data_source_from_ragged

        array = make_ragged_array(array)
        data_source = data_source_from_ragged(
            array, dims, max_partition_bytes or self._SUGGESTED_MAX_UPLOAD_SIZE
        )
        client = await self.new(
            StructureFamily.ragged,
            [data_source],
            key=key,
            metadata=metadata,
            specs=specs,
            access_tags=access_tags,
        )
        if not client.chunked:
            await client.write(array)
        else:
            # The leftmost dimension of a ragged array is always chunked.
            row_chunks = data_source.structure.chunks[0]
            assert row_chunks is not None
            divisions = numpy.cumsum((0, *row_chunks))
            starts, stops = divisions[:-1], divisions[1:]
            # The blocks are written sequentially, NOT concurrently: ragged
            # storage is designed for a single producer per dataset, and its
            # SQL backend does not accept concurrent chunk writes.
            for block_id, (start, stop) in enumerate(zip(starts, stops, strict=True)):
                await client._write_block(array[start:stop], block_id)
        return client

    async def write_table(
        self,
        data: Any,
        *,
        key: str | None = None,
        metadata: dict[str, Any] | None = None,
        specs: Specs = None,
        access_tags: list[str] | None = None,
    ) -> Any:
        """Write tabular data (a pandas DataFrame or dict of arrays).

        See the synchronous `Container.write_table` for parameters. Unlike
        the synchronous client, dask dataframes are not supported.
        """
        from .._protocol.table import data_source_from_table

        if hasattr(data, "__dask_graph__"):
            # Refuse before the node is created, so that no empty node is
            # left behind.
            raise TypeError(
                "The async client cannot write a dask dataframe. "
                "Compute it into a pandas DataFrame first."
            )
        client = await self.new(
            StructureFamily.table,
            [data_source_from_table(data)],
            key=key,
            metadata=metadata or {},
            specs=specs or [],
            access_tags=access_tags,
        )
        await client.write(data)
        return client

    async def create_appendable_table(
        self,
        schema: Any,
        npartitions: int = 1,
        *,
        key: str | None = None,
        metadata: dict[str, Any] | None = None,
        specs: Specs = None,
        access_tags: list[str] | None = None,
        table_name: str | None = None,
    ) -> Any:
        """Initialize a table whose rows can be appended to a partition.

        See the synchronous `Container.create_appendable_table` for
        parameters.
        """
        from .._protocol.table import data_source_for_appendable_table

        return await self.new(
            StructureFamily.table,
            [data_source_for_appendable_table(schema, npartitions, table_name)],
            key=key,
            metadata=metadata or {},
            specs=specs or [],
            access_tags=access_tags,
        )


class AsyncCompositeClient(AsyncContainer):
    """A composite node, presented as the plain container of its parts.

    The synchronous `CompositeClient` lists the columns of a composite's
    tables as entries of their own, and reads all parts as one dataset. The
    async client does neither: the entries here are the parts themselves
    (arrays, tables, ...), each read with its own client.

    Writing into a composite is refused. A composite constrains its parts
    (e.g. a new array may not share its key with a table column), and only
    the synchronous client checks these constraints before it writes.
    """

    async def new(self, *args: Any, **kwargs: Any) -> NoReturn:
        raise NotImplementedError(
            "The async client cannot write into a composite node. "
            "Use the synchronous client, which checks the composite's "
            "constraints on its parts."
        )


class AsyncDeepSearchResults(CommonDeepSearchResults):
    """Lazy, paginated results of `AsyncContainer.search_deep(...)`.

    Keys are tuples of path segments relative to the container that the
    search was performed on. Values are ordinary live async client nodes.
    Unlike the synchronous `DeepSearchResults`, this is not a `Mapping`
    (dunder protocols cannot await): use `await results.len()`,
    `async for` over `keys()` / `values()` / `items()`, and
    `await results.lookup(key)` / `get(key)`.
    """

    def __repr__(self) -> str:
        return f"<{type(self).__name__}>"

    async def len(self) -> int:
        "The number of results."
        if (length := self._length_from_cache()) is not None:
            return length
        draft = self._pages_builder.draft_request_count()
        content = (await self.context.send(draft)).json()
        return self._cache_length(self._pages_builder.parse_response_count(content))

    async def items(
        self, page_size: int | None = None
    ) -> AsyncIterator[tuple[tuple[str, ...], Any]]:
        "Iterate over (key, client) pairs, in pages."
        _check_page_size(page_size)
        next_page_url: str | None = self._pages_builder.first_page_link(0, page_size)
        while next_page_url is not None:
            draft = self._pages_builder.draft_request_read_page(next_page_url)
            content = (await self.context.send(draft)).json()
            self._cache_length(self._pages_builder.parse_response_count(content))
            for item in content["data"]:
                yield (
                    self._result_key(item),
                    client_for_item(
                        self.context,
                        self.structure_clients,
                        item,
                        include_data_sources=self._include_data_sources,
                    ),
                )
            next_page_url = content["links"]["next"]

    async def keys(
        self, page_size: int | None = None
    ) -> AsyncIterator[tuple[str, ...]]:
        "Iterate over the result keys, in pages."
        async for key, _value in self.items(page_size=page_size):
            yield key

    async def values(self, page_size: int | None = None) -> AsyncIterator[Any]:
        "Iterate over the result clients, in pages."
        async for _key, value in self.items(page_size=page_size):
            yield value

    async def __aiter__(self) -> AsyncIterator[tuple[str, ...]]:
        async for key in self.keys():
            yield key

    async def lookup(self, key: str | tuple[str, ...]) -> Any:
        """Fetch the client for the result at `key`, a path or path segments.

        Raises KeyError if the key is not among the results. The async
        counterpart of the synchronous `DeepSearchResults.__getitem__`.
        """
        if isinstance(key, str):
            key = tuple(key.strip("/").split("/"))
        async for existing_key, value in self.items():
            if existing_key == key:
                return value
        raise KeyError(key)

    async def get(self, key: str | tuple[str, ...], default: Any = None) -> Any:
        "Fetch the client for the result at `key`, or `default`."
        try:
            return await self.lookup(key)
        except KeyError:
            return default
