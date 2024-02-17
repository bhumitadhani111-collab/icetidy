"""The local lake: a SQLite-backed Iceberg catalog and the telemetry table definition."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from urllib.parse import unquote, urlparse

from pyiceberg.catalog import Catalog
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.transforms import DayTransform
from pyiceberg.types import (
    DoubleType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
    TimestamptzType,
)

NAMESPACE = "telemetry"
TABLE_NAME = "readings"
TABLE_IDENT = f"{NAMESPACE}.{TABLE_NAME}"
PARTITION_FIELD = "reading_ts_day"
AUDIT_TAG = "audit-month-end"

READINGS_SCHEMA = Schema(
    NestedField(1, "building_id", StringType(), required=False),
    NestedField(2, "sensor_id", StringType(), required=False),
    NestedField(3, "reading_ts", TimestamptzType(), required=False),
    NestedField(4, "temperature_c", DoubleType(), required=False),
    NestedField(5, "occupancy", IntegerType(), required=False),
    NestedField(6, "energy_wh", LongType(), required=False),
)

READINGS_SPEC = PartitionSpec(
    PartitionField(source_id=3, field_id=1000, transform=DayTransform(), name=PARTITION_FIELD)
)


# Old metadata JSON files are the table's own business: it prunes them as it commits.
TABLE_PROPERTIES = {
    "write.metadata.delete-after-commit.enabled": "true",
    "write.metadata.previous-versions-max": "5",
}


def lake_paths(lake: Path) -> dict[str, Path]:
    lake = Path(lake).resolve()
    return {
        "root": lake,
        "catalog_db": lake / "catalog.db",
        "warehouse": lake / "warehouse",
        "simulation": lake / "simulation.json",
        "access_log": lake / "access_log.csv",
        "report": lake / "maintenance-report.json",
    }


def open_catalog(lake: Path) -> Catalog:
    paths = lake_paths(lake)
    paths["root"].mkdir(parents=True, exist_ok=True)
    return SqlCatalog(
        "icetidy",
        uri=f"sqlite:///{paths['catalog_db']}",
        warehouse=f"file://{paths['warehouse']}",
    )


def create_table(lake: Path) -> Table:
    catalog = open_catalog(lake)
    catalog.create_namespace(NAMESPACE)
    return catalog.create_table(
        TABLE_IDENT,
        schema=READINGS_SCHEMA,
        partition_spec=READINGS_SPEC,
        properties=TABLE_PROPERTIES,
    )


def load_table(lake: Path) -> Table:
    if not lake_paths(lake)["catalog_db"].exists():
        raise NoSuchTableError(f"no lake at {lake}: run `icetidy simulate` or point --lake at one")
    return open_catalog(lake).load_table(TABLE_IDENT)


class UnsupportedLake(ValueError):
    """The table refers to storage other than the local filesystem."""


def to_local_path(uri: str) -> str:
    """Turn a ``file://`` URI (or a plain path) into an absolute local path."""
    parsed = urlparse(uri)
    if parsed.scheme in ("", "file"):
        return unquote(parsed.path) if parsed.scheme else uri
    raise UnsupportedLake(f"icetidy only maintains local file lakes, got {uri!r}")


def table_root(table: Table) -> Path:
    return Path(to_local_path(table.location()))


def day_label(value: date | int) -> str:
    """ISO date for a day-transform partition value (a date or days since the epoch)."""
    if isinstance(value, int):
        value = date(1970, 1, 1) + timedelta(days=value)
    return value.isoformat()


def utc(dt: datetime) -> datetime:
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def utcnow() -> datetime:
    return datetime.now(UTC)
