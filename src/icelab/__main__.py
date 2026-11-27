"""python -m icelab"""
import logging
import tempfile
from pathlib import Path

from icelab.experiments import (concurrent_writers, delete_subscriber, fresh, partition_evolution, schema_evolution,
                                time_travel)

logging.getLogger("pyiceberg").setLevel(logging.ERROR)


def main() -> None:
    root = Path(tempfile.mkdtemp())
    cat, t = fresh(root)
    print("== 7 days, 4 loads a day, 20,000 rows each, partitioned by day(ts)")
    print("time travel + hidden partitioning:", time_travel(t))
    r, t = schema_evolution(cat, t, root)
    print("rename mb -> data_mb, add site_id:", r)
    r, t = partition_evolution(cat, t)
    print("switch new data to hour(ts):     ", r)
    print("delete subscriber 4242:          ", delete_subscriber(cat, t, root))
    print("two writers at once:             ", concurrent_writers(cat))


if __name__ == "__main__":
    main()
