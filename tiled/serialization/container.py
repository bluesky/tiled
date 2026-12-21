import io

import numpy

from ..media_type_registration import default_serialization_registry
from ..structures.core import StructureFamily
from ..utils import (
    BrokenLink,
    SerializationError,
    ensure_awaitable,
    modules_available,
    safe_json_dump,
)


async def walk(node, filter_for_access, pre=None):
    """
    Yield (key_path, value) where each value is an ArrayAdapter.

    As a succinct illustration (does not literally run):

    >>> list(walk{"a": {"b": 1, "c": {"d": 2}}})
    [
        (("a", "b"), 1),
        (("a", "c", "d"), 2),
    ]
    """
    pre = pre[:] if pre else []
    if node.structure_family != StructureFamily.array:
        filtered = await filter_for_access(node)
        if hasattr(filtered, "items_range"):
            for key, value in await filtered.items_range():
                async for d in walk(value, filter_for_access, pre + [key]):
                    yield d
        elif node.structure_family == StructureFamily.table:
            for key in node.structure().columns:
                yield (pre + [key], await ensure_awaitable(filtered.get, key))
        else:
            # `items()` may be async (a brokered container).
            for key, value in await ensure_awaitable(filtered.items):
                async for d in walk(value, filter_for_access, pre + [key]):
                    yield d
    else:
        yield (pre, node)


if modules_available("h5py"):

    async def serialize_hdf5(mimetype, node, metadata, filter_for_access):
        """
        Encode everything below this node as HDF5.

        Walk node. Encode all nodes an dataframes as Groups, all arrays and columns as Datasets.
        """
        import h5py

        buffer = io.BytesIO()
        root_node = node
        soft_links = {}  # of each group, by its path
        MSG = "Metadata contains types or structure that does not fit into HDF5."
        with h5py.File(buffer, mode="w") as file:
            try:
                file.attrs.update(metadata)
            except TypeError:
                raise SerializationError(MSG)
            async for key_path, array_adapter in walk(node, filter_for_access):
                group = file
                node = root_node
                for key in key_path[:-1]:
                    if hasattr(node, "lookup_adapter"):
                        try:
                            node = await node.lookup_adapter([key])
                        except BrokenLink:
                            continue
                    else:
                        node = await ensure_awaitable(node.__getitem__, key)
                    if key in group:
                        group = group[key]
                    else:
                        group = group.create_group(key)
                        try:
                            group.attrs.update(node.metadata())
                        except TypeError:
                            raise SerializationError(MSG)
                # A container that is itself an HDF5 group tells which of its entries
                # are soft links: recreate them instead of writing a copy of their data.
                if tuple(key_path[:-1]) not in soft_links:
                    soft_links[tuple(key_path[:-1])] = (
                        await ensure_awaitable(node.soft_links)
                        if hasattr(node, "soft_links")
                        else {}
                    )
                if soft_link := soft_links[tuple(key_path[:-1])].get(key_path[-1]):
                    group[key_path[-1]] = h5py.SoftLink(soft_link)
                    continue
                data = await ensure_awaitable(array_adapter.read)
                if getattr(data, "dtype", numpy.dtype("f8")).kind in ("O", "U"):
                    # Strings, as from a table column. HDF5 has no fixed-width
                    # Unicode type.
                    data = numpy.array([str(v) for v in data], dtype=object)
                    dataset = group.create_dataset(
                        key_path[-1], data=data, dtype=h5py.string_dtype()
                    )
                else:
                    dataset = group.create_dataset(key_path[-1], data=data)
                for k, v in array_adapter.metadata().items():
                    dataset.attrs.create(k, v)
        return buffer.getbuffer()

    default_serialization_registry.register(
        StructureFamily.container, "application/x-hdf5", serialize_hdf5
    )

if modules_available("meteorjson"):

    async def serialize_json(mimetype, node, metadata, filter_for_access):
        "Export node to JSON, with each node having a 'contents' and 'metadata' sub-key."
        root_node = node
        to_serialize = {"contents": {}, "metadata": dict(root_node.metadata())}
        async for key_path, array_adapter in walk(node, filter_for_access):
            d = to_serialize["contents"]
            node = root_node
            for key in key_path:
                if hasattr(node, "lookup_adapter"):
                    try:
                        node = await node.lookup_adapter([key])
                    except BrokenLink:
                        continue
                else:
                    node = await ensure_awaitable(node.__getitem__, key)
                if key not in d:
                    d[key] = {"contents": {}, "metadata": dict(node.metadata())}
                d = d[key]["contents"]
        return safe_json_dump(to_serialize)

    default_serialization_registry.register(
        StructureFamily.container, "application/json", serialize_json
    )
