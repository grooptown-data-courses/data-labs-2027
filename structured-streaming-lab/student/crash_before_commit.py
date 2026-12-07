"""Part 4 ★: turn the checkpoint of Part 1 into the worst case of the slides: "crash AFTER the write, BEFORE the commit".

  CRASH_AFTER=6 python part1_kafka_to_fmt.py   # stop after 6 micro-batches (batches 0-5 done, batch 6 only planned)
  python crash_before_commit.py                # last committed batch N: files + sink log kept, commits/N removed
  python part1_kafka_to_fmt.py                 # restart: Spark re-runs batch N with the SAME offsets, the sink skips it (0 input rows)
  python check_results.py                      # Part 1: OK, no duplicate

`CRASH_AFTER` alone is a clean stop: Spark has committed batch N and at most planned N+1 (offsets/N+1, no file in the sink log).
A real crash can also hit the moment between "the sink has written batch N" and "commits/N is written". Waiting for that moment
with a kill is a matter of luck, so this script builds it on purpose. It only touches the checkpoint of the `fmt` query:
  - deletes offsets/M for every batch M after the last committed batch N (planned, never written: as if the crash came earlier),
  - deletes commits/N (each time with its hidden checksum file .N.crc).
Result: offsets/N exists, the sink's own log (_spark_metadata/N) says the files of batch N are written, commits/N is missing."""
from pathlib import Path

from common import FMT_STATUS, checkpoint, record


def ids(folder):
    return sorted(int(p.name) for p in Path(folder).iterdir() if p.name.isdigit()) if Path(folder).is_dir() else []


ck = Path(checkpoint("part1_fmt"))
offsets, commits, sink_log = ids(ck / "offsets"), ids(ck / "commits"), ids(Path(FMT_STATUS) / "_spark_metadata")
if not commits:
    raise SystemExit("No committed batch in " + str(ck) + ": run `CRASH_AFTER=6 python part1_kafka_to_fmt.py` first.")
n = commits[-1]
if n not in sink_log or n not in offsets:
    raise SystemExit(f"Batch {n}: offsets/{n} or _spark_metadata/{n} missing, nothing to simulate. Run `python reset.py part1` and start again.")

def delete(folder, batch):
    """Delete the batch file and its hidden checksum (.N.crc): a leftover .crc makes Spark fail when it writes the file again."""
    for name in (str(batch), f".{batch}.crc"):
        (ck / folder / name).unlink(missing_ok=True)


print(f"before: offsets {offsets}  commits {commits}  sink log {sink_log}")
for m in [m for m in offsets if m > n]:
    delete("offsets", m)
    print(f"deleted offsets/{m}   (batch {m} was planned, not written: as if the crash came before it)")
delete("commits", n)
print(f"deleted commits/{n}   (batch {n}: its files are in the sink, its commit is not)")
print(f"after:  offsets {ids(ck / 'offsets')}  commits {ids(ck / 'commits')}  sink log {ids(Path(FMT_STATUS) / '_spark_metadata')}")
record("4.prepared", n)                      # check_results.py: the restart must re-run this batch (step 4.5 ★)
print(f"Restart part1_kafka_to_fmt.py: what will Spark do with batch {n}? Then run check_results.py.")
