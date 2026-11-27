import logging
from pathlib import Path

import pytest

from icelab.experiments import (concurrent_writers, delete_subscriber, fresh, partition_evolution, schema_evolution,
                                time_travel)

logging.getLogger("pyiceberg").setLevel(logging.ERROR)


@pytest.fixture
def lab(tmp_path):
    cat, t = fresh(tmp_path, days=7)
    return cat, t, tmp_path


def test_each_load_is_a_snapshot_and_old_ones_stay_readable(lab):
    r = time_travel(lab[1])
    assert r["snapshots"] == 28 and r["rows_after_day_3"] * 7 == r["rows_now"] * 3


def test_day_filter_prunes_to_that_days_files(lab):
    assert time_travel(lab[1])["files_for_day_5"] == "4/28"


def test_rename_keeps_old_values_without_rewriting(lab):
    cat, t, root = lab
    r, _ = schema_evolution(cat, t, root)
    assert r["old_rows_data_mb_intact"] and r["old_files_still_used_as_is"] == "28/28"
    assert r["plain_parquet_rows_with_data_mb_null"].startswith("560,000")


def test_hourly_spec_reads_less_for_new_data_only(lab):
    cat, t, root = lab
    _, t = schema_evolution(cat, t, root)
    r, _ = partition_evolution(cat, t)
    assert r["specs"] == 2 and r["new_hour_rows_read"] < r["old_hour_rows_read"] / 3


def test_deleted_rows_linger_in_unreferenced_files(lab):
    cat, t, root = lab
    r = delete_subscriber(cat, t, root)
    assert r["rows_in_table"] == 0 and r["rows_via_time_travel_before_expiry"] > 0
    assert r["rows_still_in_files_on_disk"] > 0 and r["unreferenced_files"] > 0


def test_concurrent_appends_both_land_and_stale_overwrite_is_refused(lab):
    r = concurrent_writers(lab[0])
    assert r["two_appends_rows_added"] == 20 and r["stale_overwrite_after_a_delete"] is not None
