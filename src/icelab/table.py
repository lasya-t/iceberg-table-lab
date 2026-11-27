"""An Iceberg table of mobile usage events on a local SQLite catalog (no JVM, no server)."""
from __future__ import annotations

import datetime as dt
from pathlib import Path

import numpy as np
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import DayTransform
from pyiceberg.types import DoubleType, IntegerType, LongType, NestedField, StringType, TimestampType

SCHEMA = Schema(
    NestedField(1, "event_id", LongType(), required=False),
    NestedField(2, "sub_id", IntegerType(), required=False),
    NestedField(3, "event_type", StringType(), required=False),
    NestedField(4, "ts", TimestampType(), required=False),
    NestedField(5, "mb", DoubleType(), required=False),
)
DAY_SPEC = PartitionSpec(PartitionField(source_id=4, field_id=1000, transform=DayTransform(), name="ts_day"))
START = dt.datetime(2025, 3, 1)


def catalog(root: str | Path) -> SqlCatalog:
    root = Path(root).resolve()
    root.mkdir(parents=True, exist_ok=True)
    return SqlCatalog("lab", uri=f"sqlite:///{root}/catalog.db", warehouse=f"file://{root}/warehouse")


def create(cat: SqlCatalog, name: str = "telco.usage"):
    if ("telco",) not in cat.list_namespaces():
        cat.create_namespace("telco")
    return cat.create_table(name, schema=SCHEMA, partition_spec=DAY_SPEC)


def batch(day: int, slot: int, rows: int = 20_000, seed: int = 0) -> pa.Table:
    """One of four loads per day (every 6 hours), covering that 6-hour window."""
    rng = np.random.default_rng(seed * 10_000 + day * 10 + slot)
    start = START + dt.timedelta(days=day, hours=6 * slot)
    secs = rng.integers(0, 6 * 3600, rows)
    return pa.table({
        "event_id": pa.array(np.arange(rows) + (day * 4 + slot) * rows, pa.int64()),
        "sub_id": pa.array(rng.integers(0, 50_000, rows), pa.int32()),
        "event_type": pa.array(rng.choice(["data", "call", "sms"], rows)),
        "ts": pa.array([start + dt.timedelta(seconds=int(s)) for s in secs], pa.timestamp("us")),
        "mb": pa.array(np.round(rng.exponential(30, rows), 2)),
    })


def load_days(table, days: int, rows: int = 20_000) -> None:
    for d in range(days):
        for slot in range(4):
            table.append(batch(d, slot, rows))


def planned_files(table, row_filter: str = "True", snapshot_id: int | None = None) -> tuple[int, int]:
    scan = table.scan(row_filter=row_filter, snapshot_id=snapshot_id)
    return len(list(scan.plan_files())), len(list(table.scan(snapshot_id=snapshot_id).plan_files()))
