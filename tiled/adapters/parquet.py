import copy
import io
from collections.abc import Set
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import dask.dataframe
import pandas

from tiled.adapters.core import Adapter

from ..catalog.orm import Node
from ..storage import FileStorage, ObjectStorage, Storage, get_obstore_and_path
from ..structures.core import Spec, StructureFamily
from ..structures.data_source import Asset, DataSource, Management
from ..structures.table import TableStructure
from ..type_aliases import JSON
from ..utils import ensure_uri, path_from_uri
from .array import ArrayAdapter
from .dataframe import DataFrameAdapter
from .utils import init_adapter_from_catalog, init_storage_location


class ParquetDatasetAdapter(Adapter[TableStructure]):
    structure_family = StructureFamily.table

    def __init__(
        self,
        data_uris: list[str],
        structure: TableStructure,
        *,
        metadata: JSON | None = None,
        specs: list[Spec] | None = None,
    ) -> None:
        if isinstance(data_uris, str):
            data_uris = [data_uris]
        self._data_uris = list(data_uris)
        super().__init__(structure, metadata=metadata, specs=specs)

    @classmethod
    def supported_storage(cls) -> Set[type[Storage]]:
        return {FileStorage, ObjectStorage}

    @classmethod
    def from_catalog(
        cls,
        data_source: DataSource[TableStructure],
        node: Node,
        /,
        **kwargs: Any | None,
    ) -> "ParquetDatasetAdapter":
        return init_adapter_from_catalog(cls, data_source, node, **kwargs)

    @classmethod
    def from_uris(
        cls,
        *data_uris: str,
        **kwargs: Any | None,
    ) -> "ParquetDatasetAdapter":
        # Each URI is one partition of a single table; infer the structure from
        # all of them together.
        paths = [path_from_uri(uri) for uri in data_uris]
        ddf = dask.dataframe.read_parquet(paths, **kwargs)
        structure = TableStructure.from_dask_dataframe(ddf)
        return cls(list(data_uris), structure)

    def generate_data_sources(
        self,
        mimetype: str,
        item: str | Path,
        is_directory: bool,
        size: int | None = None,
        parameters: dict[str, Any] | None = None,
    ) -> list[DataSource[TableStructure]]:
        return [
            DataSource(
                structure_family=self.structure_family,
                mimetype=mimetype,
                structure=self.structure(),
                parameters=parameters or {},
                management=Management.external,
                assets=[
                    Asset(
                        data_uri=ensure_uri(item),
                        is_directory=is_directory,
                        parameter="data_uris",  # PLURAL: adapter expects a list
                        size=size,
                        num=0,  # this is the first (and here only) partition
                    )
                ],
            )
        ]

    @staticmethod
    def _load_partition(
        data_uri: str, fields: list[str] | None
    ) -> dask.dataframe.DataFrame | pandas.DataFrame | None:
        """Read the given columns of one partition, by default all of them.

        Return None if the partition has not been written yet.
        """
        if urlparse(data_uri).scheme == "file":
            filepath = path_from_uri(data_uri)
            if not filepath.exists():
                return None
            return dask.dataframe.read_parquet(filepath, columns=fields)
        store, path = get_obstore_and_path(data_uri)
        try:
            # One request for the whole object, whatever the columns.
            buffer = store.get(path).bytes()
        except FileNotFoundError:
            return None
        return pandas.read_parquet(io.BytesIO(buffer), columns=fields)

    def _dataframe_adapter(
        self, data_uris: list[str], fields: list[str] | None
    ) -> DataFrameAdapter:
        "Wrap the given partitions, loading only the given columns of each."
        for field in fields or []:
            if field not in self.structure().columns:
                raise KeyError(field)
        return DataFrameAdapter(
            [self._load_partition(uri, fields) for uri in data_uris],
            self._structure,
            specs=self.specs,
            metadata=self.metadata(),
        )

    @classmethod
    def init_storage(
        cls,
        storage: Storage,
        data_source: DataSource[TableStructure],
        path_parts: list[str],
    ) -> DataSource[TableStructure]:
        data_source = copy.deepcopy(data_source)  # Do not mutate caller input.
        data_uri = init_storage_location(storage, path_parts)
        assets = [
            Asset(
                data_uri=f"{data_uri}/partition-{i}.parquet",
                is_directory=False,
                parameter="data_uris",
                num=i,
            )
            for i in range(data_source.structure.npartitions)
        ]
        data_source.assets.extend(assets)
        return data_source

    def write_partition(
        self, partition: int, data: dask.dataframe.DataFrame | pandas.DataFrame
    ) -> None:
        """Write data to a specific partition

        Parameters
        ----------
        partition : int
            index of the partition to be written to
        data : dask.dataframe.DataFrame or pandas.DataFrame
            data to be written

        """
        data_uri = self._data_uris[partition]
        if urlparse(data_uri).scheme == "file":
            data.to_parquet(path_from_uri(data_uri))
        else:
            store, path = get_obstore_and_path(data_uri)
            buffer = io.BytesIO()
            data.to_parquet(buffer)
            store.put(path, buffer.getvalue())

    def write(self, data: dask.dataframe.DataFrame | pandas.DataFrame) -> None:
        if self.structure().npartitions != 1:
            raise NotImplementedError
        self.write_partition(0, data)

    def read(self, fields: list[str] | None = None) -> pandas.DataFrame:
        return self._dataframe_adapter(self._data_uris, fields).read(fields)

    def read_partition(
        self, partition: int, fields: list[str] | None = None
    ) -> pandas.DataFrame:
        # Read only the requested partition.
        adapter = self._dataframe_adapter([self._data_uris[partition]], fields)
        return adapter.read_partition(0, fields)

    def get(self, key: str) -> ArrayAdapter | None:
        if key not in self.structure().columns:
            return None
        return self._dataframe_adapter(self._data_uris, [key])[key]
