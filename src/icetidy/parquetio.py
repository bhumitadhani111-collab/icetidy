"""Writing Parquet data files that an Iceberg table can adopt."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.io.pyarrow import schema_to_pyarrow
from pyiceberg.table import Table

from icetidy.lake import to_local_path


def arrow_schema_with_ids(table: Table) -> pa.Schema:
    """The table's current schema as Arrow, with Parquet field ids so readers resolve by id."""
    return schema_to_pyarrow(table.schema(), include_field_ids=True)


def write_data_file(table: Table, rows: pa.Table, path: str) -> int:
    """Write ``rows`` (already in the table's current schema) to ``path``; return its size."""
    target = arrow_schema_with_ids(table)
    aligned = rows.select(target.names).cast(target)
    local = Path(to_local_path(path))
    local.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(aligned, local, compression="zstd", write_statistics=True)
    return local.stat().st_size
