"""Each function shows one Iceberg behaviour and measures it."""
from __future__ import annotations

import datetime as dt
import glob
import logging
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.transforms import HourTransform
from pyiceberg.types import IntegerType

from icelab.table import batch, catalog, create, load_days, planned_files

logging.getLogger("pyiceberg").setLevel(logging.ERROR)
DAY5 = "ts >= '2025-03-05T00:00:00' and ts < '2025-03-06T00:00:00'"


def fresh(root: Path, days: int = 7):
    cat = catalog(root)
    t = create(cat)
    load_days(t, days)
    return cat, cat.load_table("telco.usage")


def time_travel(t) -> dict:
    snaps = t.snapshots()
    after_day3 = snaps[11]  # 4 loads per day: snapshot 12 closes day 3
    return {"snapshots": len(snaps), "rows_now": t.scan().to_arrow().num_rows,
            "rows_after_day_3": t.scan(snapshot_id=after_day3.snapshot_id).to_arrow().num_rows,
            "files_for_day_5": "{}/{}".format(*planned_files(t, DAY5))}


def schema_evolution(cat, t, root: Path) -> dict:
    """Rename a column and add one. Iceberg tracks columns by field ID, so old files need no rewrite."""
    files_before = {task.file.file_path for task in t.scan().plan_files()}
    total_before = pc.sum(t.scan().to_arrow().column("mb")).as_py()
    with t.update_schema() as u:
        u.rename_column("mb", "data_mb")
        u.add_column("site_id", IntegerType())
    t = cat.load_table("telco.usage")
    new = batch(7, 0).rename_columns(["event_id", "sub_id", "event_type", "ts", "data_mb"])
    t.append(new.append_column("site_id", pa.array([17] * new.num_rows, pa.int32())))
    data = t.scan().to_arrow()
    old_part = data.filter(pc.less(data.column("ts"), pa.scalar(dt.datetime(2025, 3, 8), pa.timestamp("us"))))
    # the same change on a plain folder of Parquet files, read by column name
    plain = root / "plain"
    plain.mkdir()
    for i, f in enumerate(sorted(glob.glob(str(root / "warehouse/**/*.parquet"), recursive=True))[:28]):
        pq.write_table(pq.read_table(f), plain / f"old-{i:03d}.parquet")
    pq.write_table(new, plain / "new.parquet")
    nulls = duckdb.sql(f"SELECT count(*) FILTER (WHERE data_mb IS NULL), count(*) FROM "
                       f"read_parquet('{plain}/*.parquet', union_by_name = true)").fetchall()[0]
    files_after = {task.file.file_path for task in t.scan().plan_files()}
    return {"old_files_still_used_as_is": f"{len(files_before & files_after)}/{len(files_before)}",
            "old_rows_data_mb_intact": abs(pc.sum(old_part.column("data_mb")).as_py() - total_before) < 1e-6,
            "plain_parquet_rows_with_data_mb_null": f"{nulls[0]:,} of {nulls[1]:,}"}, t


def partition_evolution(cat, t) -> tuple[dict, object]:
    """Switch new data from daily to hourly partitions. Old files keep their layout; nothing is rewritten."""
    with t.update_spec() as u:
        u.add_field("ts", HourTransform(), "ts_hour")
        u.remove_field("ts_day")
    t = cat.load_table("telco.usage")
    b = batch(8, 1).rename_columns(["event_id", "sub_id", "event_type", "ts", "data_mb"])
    for h in range(6):  # six one-hour loads on day 9
        part = b.filter(pc.equal(pc.hour(b.column("ts")), 6 + h))
        t.append(part.append_column("site_id", pa.array([17] * part.num_rows, pa.int32())))
    old_hour = "ts >= '2025-03-03T07:00:00' and ts < '2025-03-03T08:00:00'"
    new_hour = "ts >= '2025-03-09T07:00:00' and ts < '2025-03-09T08:00:00'"
    rows = lambda f: sum(task.file.record_count for task in t.scan(row_filter=f).plan_files())
    return {"specs": len(t.specs()), "old_hour_files": planned_files(t, old_hour)[0],
            "old_hour_rows_read": rows(old_hour), "new_hour_files": planned_files(t, new_hour)[0],
            "new_hour_rows_read": rows(new_hour)}, t


def delete_subscriber(cat, t, root: Path, sub_id: int = 4242) -> dict:
    """A deletion request: gone from the table, still in time travel, and still on disk."""
    before_id = t.current_snapshot().snapshot_id
    t.delete(f"sub_id == {sub_id}")
    t = cat.load_table("telco.usage")
    in_table = t.scan(row_filter=f"sub_id == {sub_id}").to_arrow().num_rows
    in_old_snapshot = t.scan(row_filter=f"sub_id == {sub_id}", snapshot_id=before_id).to_arrow().num_rows
    t.maintenance.expire_snapshots().older_than(dt.datetime.now() + dt.timedelta(seconds=1)).commit()
    t = cat.load_table("telco.usage")
    files = glob.glob(str(root / "warehouse/**/*.parquet"), recursive=True)
    live = {task.file.file_path.replace("file://", "") for task in t.scan().plan_files()}
    on_disk = duckdb.sql(f"SELECT count(*) FROM read_parquet({files}, union_by_name = true) "
                         f"WHERE sub_id = {sub_id}").fetchall()[0][0]
    return {"rows_in_table": in_table, "rows_via_time_travel_before_expiry": in_old_snapshot,
            "snapshots_after_expiry": len(t.snapshots()), "parquet_files_on_disk": len(files),
            "files_the_table_uses": len(live), "rows_still_in_files_on_disk": on_disk,
            "unreferenced_files": len(set(files) - live)}


def concurrent_writers(cat) -> dict:
    t = cat.load_table("telco.usage")
    a, b = cat.load_table("telco.usage"), cat.load_table("telco.usage")
    small = t.scan(limit=10).to_arrow()
    before = t.scan().to_arrow().num_rows
    a.append(small)
    b.append(small)  # stale metadata: pyiceberg retries the append on top of a's commit
    after = cat.load_table("telco.usage").scan().to_arrow().num_rows
    c, d = cat.load_table("telco.usage"), cat.load_table("telco.usage")
    c.delete("event_type == 'sms'")
    try:
        d.overwrite(small)  # built on a table that still had the sms rows
        refused = None
    except (CommitFailedException, Exception) as e:  # noqa: BLE001  ValidationException isn't exported
        refused = type(e).__name__
    return {"two_appends_rows_added": after - before, "stale_overwrite_after_a_delete": refused}
