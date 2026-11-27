# iceberg-table-lab

Hands-on Apache Iceberg with **PyIceberg and a local SQLite catalog**: no JVM, no server, no cloud. A table
of mobile usage events gets daily loads, a column rename, a partition change, a deletion request, and two
writers at once. Each behaviour is measured, and where it helps, compared with what a plain folder of Parquet
files would do.

This builds on [small-file-compaction](https://github.com/lasya-t/small-file-compaction), which showed why
readers should trust a list of files rather than a directory listing. Iceberg is that idea, done properly.

## Results (`PYTHONPATH=src python -m icelab`)

7 days × 4 loads × 20,000 rows, partitioned by `day(ts)`.

**Snapshots and time travel.** Each load is a snapshot (28 in total). The table holds 560,000 rows today,
and reading as of snapshot 12 returns exactly the first 3 days (240,000).

**Hidden partitioning.** A query filters on `ts` only, never on a partition column, and Iceberg plans
**4 of 28 files** for one day. Nobody has to remember to add `WHERE dt = ...`.

**Schema evolution by field ID.** Renaming `mb` to `data_mb` and adding `site_id`:

| | Iceberg | Plain Parquet folder, read by name |
|---|---|---|
| old files rewritten | **0 of 28** | (nothing to rewrite) |
| old rows' `data_mb` | intact, same total | **NULL for 560,000 of 580,000 rows** |

Iceberg keeps each column's field ID, so old files still map to the renamed column. A reader that matches
Parquet columns by name sees `mb` in old files and `data_mb` in new ones, and every old value silently
becomes NULL.

**Partition evolution.** New data switches from `day(ts)` to `hour(ts)`. The table now has 2 specs and
old files aren't rewritten. A one-hour query on old data reads one 6-hour file (20,000 rows); the same query
on new data reads one hourly file (3,359 rows). The layout can improve going forward without a backfill.

**Deleting a subscriber** (for example, a privacy request for subscriber 4242):

| After | Rows found |
|---|---|
| `table.delete("sub_id == 4242")`, current table | 0 |
| time travel to the snapshot before the delete | **8** |
| `expire_snapshots`, table metadata | 1 snapshot left |
| …but Parquet files on disk | **8 rows** still in 7 files the table no longer uses (77 files on disk, 70 in use) |

A delete makes a new snapshot that rewrites the affected files. The old files stay, so time travel still
works. Expiring snapshots removes the history from the **metadata**, but PyIceberg doesn't delete the
unreferenced data files. Physically erasing data needs an orphan-file cleanup step (Spark's
`remove_orphan_files`, or a script that compares the files on disk with the files the table uses). The delete
alone isn't enough to satisfy a deletion request.

**Two writers at once.**

- Two appends from the same stale table metadata: the second commit fails, PyIceberg retries it on top of
  the first, and **both appends land** (20 rows added).
- An overwrite planned before someone else's delete is **refused** with a `ValidationException`. Iceberg's
  optimistic concurrency checks that what the writer read is still true, instead of silently merging.

## Run

```bash
pip install -r requirements.txt
PYTHONPATH=src python -m icelab     # ~20 s; creates a throwaway catalog in a temp folder
pytest -q
```
