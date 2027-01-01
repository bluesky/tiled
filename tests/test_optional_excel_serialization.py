import subprocess
import sys
from textwrap import dedent

import pytest


@pytest.mark.parametrize("excel_available", [False, True])
def test_excel_dependency_is_optional(excel_available):
    if excel_available:
        pytest.importorskip("openpyxl")

    # Serializer registration occurs at import time. Use a fresh process
    # for each dependency configuration so no registrations leak between them.
    code = dedent(
        """
        import io
        import json
        import sys

        excel_available = sys.argv[1] == "True"
        if not excel_available:
            sys.modules["openpyxl"] = None

        import pandas
        import xarray

        from tiled.adapters.mapping import MapAdapter
        from tiled.adapters.table import TableAdapter
        from tiled.adapters.xarray import DatasetAdapter
        from tiled.client import Context, from_context
        from tiled.server.app import build_app
        from tiled.utils import XLSX_MIME_TYPE

        tree = MapAdapter({
            "table": TableAdapter.from_pandas(
                pandas.DataFrame({"value": [1, 2]})
            ),
            "dataset": DatasetAdapter.from_dataset(
                xarray.Dataset({"value": ("sample", [3, 4])})
            ),
        })
        with Context.from_app(build_app(tree)) as context:
            client = from_context(context)
            for key, values in [("table", [1, 2]), ("dataset", [3, 4])]:
                node = client[key]
                assert (XLSX_MIME_TYPE in node.formats) == excel_available

                # Existing non-Excel exports must still work.
                buffer = io.BytesIO()
                node.export(buffer, format="text/csv")
                buffer.seek(0)
                assert pandas.read_csv(buffer)["value"].tolist() == values

                buffer = io.BytesIO()
                node.export(buffer, format="application/json")
                assert json.loads(buffer.getvalue())["value"] == values

                if excel_available:
                    buffer = io.BytesIO()
                    node.export(buffer, format=XLSX_MIME_TYPE)
                    buffer.seek(0)
                    assert pandas.read_excel(buffer)["value"].tolist() == values
        """
    )
    subprocess.check_call([sys.executable, "-c", code, str(excel_available)])


def test_table_json_serializers_without_excel():
    # This also isolates the table serializer from server startup so the
    # optional Excel import failure cannot mask a JSON serialization failure.
    code = dedent(
        """
        import json
        import sys

        sys.modules["openpyxl"] = None
        import pandas
        import tiled.serialization.table
        from tiled.media_type_registration import default_serialization_registry

        df = pandas.DataFrame({
            "value": [1, 2],
            "timestamp": [pandas.Timestamp("2026-01-01"), pandas.NaT],
        })
        expected = {
            "value": [1, 2],
            "timestamp": ["2026-01-01T00:00:00", None],
        }
        serialize_json = default_serialization_registry.dispatch(
            "table", "application/json"
        )
        assert json.loads(serialize_json("application/json", df, {})) == expected

        serialize_json_seq = default_serialization_registry.dispatch(
            "table", "application/json-seq"
        )
        records = list(serialize_json_seq("application/json-seq", df, {}))
        assert [json.loads(record[1:]) for record in records] == [
            {"value": 1, "timestamp": "2026-01-01T00:00:00"},
            {"value": 2, "timestamp": None},
        ]
        """
    )
    subprocess.check_call([sys.executable, "-c", code])
