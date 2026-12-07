"""Catch up: build the state where a part starts, when an earlier part is not done.     python catchup.py N

  python catchup.py 2   writes the REFERENCE fmt table of Part 1 (from Kafka, with the given clean_stream.py), so that
                        Part 2 can start. Asks first. Your code is never touched; an existing fmt table or Part 2
                        output is renamed <name>.bak-<time>, never deleted. The table carries a _CATCHUP marker:
                        check_results.py shows its Part 1 checks as ↺ (given, not your work).
                        To do Part 1 yourself later: python reset.py part1, then python part1_kafka_to_fmt.py.
  python catchup.py 1|3 Parts 1 and 3 read only Kafka: their catch-up is python fill_topic.py.
  python catchup.py 4   Part 4 restarts YOUR Part 1 query: finish Part 1 first (or read Part 4 with the teacher).
Options: --yes (answer yes to the question).
"""
import os
import sys
import time
from pathlib import Path

if "--yes" in sys.argv[1:]:
    os.environ["LAB_YES"] = "1"

from common import AGG_OCCUPANCY, FMT_STATUS, ask, checkpoint, forget  # noqa: E402

MARKER = "_CATCHUP"


def _has_data(path):
    return Path(path).exists() and any(Path(path).rglob("*.parquet"))


def run(n, confirm=True):
    if n in (1, 3):
        print(f"Part {n} reads only the Kafka topic velib-stations: its catch-up is  python fill_topic.py")
        return
    if n == 4:
        print("Part 4 stops and restarts YOUR Part 1 query: finish Part 1 first (python check_results.py 1).")
        return
    if n != 2:
        sys.exit("usage: python catchup.py 2      (Parts 1 and 3: python fill_topic.py)")
    stamp = time.strftime("%Y%m%d-%H%M%S")
    moved = [p for p in (FMT_STATUS, checkpoint("part1_fmt"), AGG_OCCUPANCY, checkpoint("part2_occupancy"),
                         checkpoint("part2_rhythm")) if Path(p).exists()]
    print("catchup.py 2: writes the reference fmt table of Part 1 (about 30 s), from topic velib-stations.")
    if moved:
        print("  Already there (renamed <name>.bak-" + stamp + ", not deleted):")
        for p in moved:
            print("   ", Path(p).relative_to(Path(FMT_STATUS).parents[3]))
    if confirm and not ask("Go on?"):
        print("Nothing changed.")
        return
    for p in moved:
        Path(p).rename(f"{p}.bak-{stamp}")
    forget(["2."])                                      # Part 2 starts again from zero

    from pyspark.sql import functions as F

    from clean_stream import valid_polls
    from common import get_spark, watch
    spark = get_spark("catchup-part2")
    q = (
        valid_polls(spark).withColumn("date", F.to_date("polled_at"))
        .repartition("date")
        .writeStream.queryName("catchup-fmt")
        .format("parquet").outputMode("append")
        .option("path", FMT_STATUS)
        .option("checkpointLocation", checkpoint("part1_fmt"))
        .partitionBy("date")
        .trigger(availableNow=True)
        .start()
    )
    watch(q, "catchup-fmt")
    (Path(FMT_STATUS) / MARKER).write_text("written by catchup.py 2, not by your Part 1 code\n", encoding="utf-8")
    print(f"catchup.py 2 done: fmt = {spark.read.parquet(FMT_STATUS).count():,} rows (reference). "
          "Part 2 can start: python part2_windows.py")


if __name__ == "__main__":
    args = [a for a in sys.argv[1:] if a != "--yes"]
    if len(args) != 1 or not args[0].isdigit():
        sys.exit(__doc__)
    run(int(args[0]))
