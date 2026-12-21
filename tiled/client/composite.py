import itertools as it
import warnings
from collections.abc import Iterable
from typing import TYPE_CHECKING

from ..structures.core import StructureFamily
from ._protocol.dataset import assign_dataset_dims
from ._protocol.search import PaginatedCollectionBuilder
from .container import Container

if TYPE_CHECKING:
    import pyarrow


class CompositeClient(Container):
    def get_contents(self, maxlen=None, include_metadata=False):
        fixed_params = dict(self._queries_as_params)
        if not include_metadata:
            fixed_params["select_metadata"] = False
        if self._include_data_sources:
            fixed_params["include_data_sources"] = True
        builder = PaginatedCollectionBuilder(
            self.item["links"]["search"], fixed_params=fixed_params
        )
        result = {}
        next_page_url = builder.link
        while (next_page_url is not None) and (maxlen is None or len(result) < maxlen):
            content = self._send(builder.draft_request_read_page(next_page_url)).json()
            result.update({item["id"]: item for item in content["data"]})

            next_page_url = content["links"]["next"]

        return result

    @property
    def _flat_keys_mapping(self):
        result = {}
        for key, item in self.get_contents().items():
            if item["attributes"]["structure_family"] == StructureFamily.table:
                for col in item["attributes"]["structure"]["columns"]:
                    result[col] = item["id"] + "/" + col
            else:
                result[item["id"]] = item["id"]

        self._cache_length(len(result))

        return result

    @property
    def base(self):
        "Return the base Container client instead of a CompositeClient"
        return Container(
            self.context,
            item=self.item,
            structure_clients=self.structure_clients,
            queries=self._queries,
            sorting=self._sorting,
            include_data_sources=self._include_data_sources,
        )

    def _keys_slice(self, start, stop, direction, _ignore_inlined_contents=False):
        yield from it.islice(self._flat_keys_mapping.keys(), start, stop)

    def _items_slice(self, start, stop, direction, _ignore_inlined_contents=False):
        for key in it.islice(self._flat_keys_mapping.keys(), start, stop):
            yield key, self[key]

    def __iter__(self):
        yield from self._keys_slice(0, None, 1)

    def __len__(self):
        if (length := self._length_from_cache()) is not None:
            # Use the cached value and do not make any request.
            return length
        return len(self._flat_keys_mapping)

    def __getitem__(self, key: str, _ignore_inlined_contents=False):
        if isinstance(key, tuple):
            key = "/".join(key)
        if key in self._flat_keys_mapping:
            key = self._flat_keys_mapping[key]
        else:
            raise KeyError(
                f"Key '{key}' not found. If it refers to a table, access it via "
                f"the base Container client using `.base['{key}']` instead."
            )

        return super().__getitem__(key, _ignore_inlined_contents)

    def __contains__(self, key):
        return key in self._flat_keys_mapping.keys()

    def create_container(self, key=None, *, metadata=None, specs=None):
        """Composite nodes can not include nested containers by design."""
        raise NotImplementedError("Cannot create a container within a composite node.")

    def delete_contents(
        self,
        keys: str | Iterable[str] | None = None,
        external_only: bool = True,
    ) -> "CompositeClient":
        """Delete the contents of this Composite node.

        Only arrays or entire tables, not individual columns, can be deleted.

        Parameters
        ----------
        keys : str or list of str
            The key(s) to delete. If a list, all keys in the list will be deleted.
            If None (default), delete all contents.
        external_only : bool, optional
            If True, only delete externally-managed data. Defaults to True.
        """

        parts = set(self.base.keys())
        if keys is None:
            keys = parts
        keys = [keys] if isinstance(keys, str) else keys
        extra_keys = set(keys).difference(parts)
        if extra_keys:
            raise KeyError(
                f"Keys {extra_keys} not found in composite node parts. "
                "If the keys reference column names of a constituent "
                "table, deleting them is not supported. Use the `.base` "
                "accessor to the Container client to delete the entire table."
            )

        return super().delete_contents(keys, external_only=external_only)

    def read(self, variables=None, dim0=None):
        """Download the contents of a composite node as an xarray.Dataset.

        Parameters
        ----------
        variables (list, optional) : List of variable names to read. If None, all
            variables are read. Defaults to None.
        dim0 (str, optional) : Name of the dimension to use for the first dimension;
            if None (default), each array will have its own dimension name. The dims tuple,
            if specified in the structure, takes precedence over this.

        Returns
        -------
        xarray.Dataset: The dataset containing the requested variables.
        """

        import pandas
        import xarray

        from .array import ArrayClient, DaskArrayClient, count_fetches

        contents = self.get_contents()

        # Count total eagerly-fetched requests for the progress bar.
        # Array/sparse: eager when the client is ArrayClient (the numpy subclass);
        # DaskArrayClient (the base) returns a lazy dask array — nothing fetched yet.
        # Note: ArrayClient inherits DaskArrayClient, so check the eager subclass first.
        # The lazy read is chunked by sub-fetch, so its chunk count is the
        # number of HTTP requests (1 for small arrays, N sub-slices for large
        # ones) — and building it fetches nothing.
        # Table: always eager (npartitions fetches).
        # Awkward: always eager (1 fetch).
        total_fetches = 0
        array_clients = {}  # looked up once, used for counting and for reading
        table_columns = {}  # the requested columns of each table that has any
        for part, item in contents.items():
            sf = item["attributes"]["structure_family"]
            if sf in {StructureFamily.array, StructureFamily.sparse}:
                if (variables is None) or (part in variables):
                    array_client = array_clients[part] = self.base[part]
                    if isinstance(array_client, ArrayClient):
                        # Building the lazy read fetches nothing.
                        total_fetches += count_fetches(
                            DaskArrayClient.read(array_client)
                        )
            elif sf in (StructureFamily.awkward, StructureFamily.ragged):
                if (variables is None) or (part in variables):
                    total_fetches += 1
            elif sf == StructureFamily.table:
                structure = item["attributes"]["structure"]
                columns = structure.get("columns", [])
                requested = [
                    column
                    for column in columns
                    if (variables is None) or (column in variables)
                ]
                if requested:
                    table_columns[part] = requested
                    total_fetches += structure.get("npartitions", 1)

        with self.context.tracking_progress(total=total_fetches):
            array_dims = {}
            data_vars = {}
            for part, item in contents.items():
                # Read all or selective arrays/columns.
                if item["attributes"]["structure_family"] == StructureFamily.bytes:
                    # Bytes children are opaque payloads with no xarray representation.
                    # Silently skip them when reading the whole composite; raise if
                    # the caller named one explicitly so typos surface clearly.
                    if variables is not None and part in variables:
                        raise ValueError(
                            f"Cannot read bytes-family child {part!r} as part of "
                            "a composite xarray.Dataset. Bytes payloads are opaque; "
                            "download them via /asset/bytes/{path}?id=N using the "
                            "asset ids discovered from the node's metadata."
                        )
                    continue
                if item["attributes"]["structure_family"] in {
                    StructureFamily.array,
                    StructureFamily.sparse,
                }:
                    if (variables is None) or (part in variables):
                        array_client = array_clients[part]
                        data_vars[part] = array_client.read()
                        array_dims[part] = array_client.dims
                elif item["attributes"]["structure_family"] == StructureFamily.awkward:
                    if (variables is None) or (part in variables):
                        try:
                            data_vars[part] = self.base[part].read().to_numpy()
                        except ValueError as e:
                            raise ValueError(
                                f"Failed to convert awkward array to numpy: {e}"
                            ) from e
                elif item["attributes"]["structure_family"] == StructureFamily.ragged:
                    if (variables is None) or (part in variables):
                        array = self.base[part].read()  # RaggedArrayClient
                        try:
                            data_vars[part] = array._impl.to_numpy()
                        except ValueError as e:
                            from ..structures.ragged import ragged_to_dense

                            data_vars[part] = ragged_to_dense(array)
                            warnings.warn(
                                f"Failed to convert ragged array to numpy: {e}. "
                                "Returning as a dense array padded with NaNs."
                            )
                elif item["attributes"]["structure_family"] == StructureFamily.table:
                    # For now, greedily load tabular data. We cannot know the shape
                    # of the columns without reading them. Future work may enable
                    # this to be lazy.
                    columns = table_columns.get(part)
                    if not columns:
                        continue  # No column of this table is requested.
                    df = self.base[part].read(columns)
                    if hasattr(df, "compute"):
                        df = df.compute()
                    for column in columns:
                        data_vars[column] = df[column].values
                        # Convert (experimental) pandas.StringDtype to numpy's unicode string dtype
                        if isinstance(data_vars[column].dtype, pandas.StringDtype):
                            data_vars[column] = data_vars[column].astype("U")
                else:
                    raise ValueError(
                        f"Unsupported structure family: {item['attributes']['structure_family']}"
                    )

        # Create xarray.Dataset from the data_vars dictionary
        dims = assign_dataset_dims(
            {name: arr.shape for name, arr in data_vars.items()}, array_dims, dim0
        )
        data_vars = {name: (dims[name], arr) for name, arr in data_vars.items()}
        return xarray.Dataset(data_vars=data_vars)

    def new(
        self,
        structure_family,
        data_sources,
        *,
        key=None,
        metadata=None,
        specs=None,
        access_tags=None,
    ):
        if key in self.keys():
            raise ValueError(f"Key '{key}' already exists in the composite node.")

        if structure_family == StructureFamily.table:
            # Ensure that the table columns do not overlap with existing keys.
            for data_source in data_sources:
                if set(data_source.structure.columns).intersection(self.keys()):
                    raise ValueError(
                        "Table columns must not overlap with existing keys in the composite node."
                    )

        return super().new(
            structure_family,
            data_sources,
            key=key,
            metadata=metadata,
            specs=specs,
            access_tags=access_tags,
        )

    def create_appendable_table(
        self,
        schema: "pyarrow.Schema",
        npartitions: int = 1,
        *,
        key=None,
        metadata=None,
        specs=None,
        access_tags=None,
        table_name: str | None = None,
    ):
        if set(self.keys()).intersection(schema.names):
            raise ValueError(
                "Table columns must not overlap with existing keys in the composite node."
            )

        return super().create_appendable_table(
            schema,
            npartitions,
            key=key,
            metadata=metadata,
            specs=specs,
            access_tags=access_tags,
            table_name=table_name,
        )
