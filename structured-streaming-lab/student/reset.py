"""Start again from zero: delete what this lab wrote under data/stream (outputs AND checkpoints).
  python reset.py          everything
  python reset.py part1    only Part 1 (fmt layer, rejected rows and their checkpoints)
  python reset.py part2    only Part 2 (hourly table and its checkpoints)
  python reset.py part3    only Part 3 (empty-station events and their checkpoint)
Changed your code and the result did not change? The checkpoint remembers that everything was already read:
reset the part, then run it again. The Kafka topics, the raw dataset, your code and my_answers.py are never touched.
The recorded steps of the part (data/lab_results.json) are forgotten too."""
import shutil
import sys
from pathlib import Path

from common import AGG_EVENTS, AGG_OCCUPANCY, FMT_REJECTED, FMT_STATUS, STREAM, checkpoint, forget

PARTS = {
    "part1": [FMT_STATUS, FMT_REJECTED, checkpoint("part1_fmt"), checkpoint("part1_rejected")],
    "part2": [AGG_OCCUPANCY, checkpoint("part2_occupancy"), checkpoint("part2_rhythm")],
    "part3": [AGG_EVENTS, checkpoint("part3_events")],
}
if len(sys.argv) > 1 and sys.argv[1] not in PARTS:
    sys.exit(f"unknown part {sys.argv[1]!r}: use one of {', '.join(PARTS)} or nothing (everything)")
targets = PARTS[sys.argv[1]] if len(sys.argv) > 1 else [str(STREAM)]
FORGET = {"part1": ["4.prepared"], "part2": ["2."], "part3": ["3."]}
forget(FORGET[sys.argv[1]] if len(sys.argv) > 1 else ["1.", "2.", "3.", "4."])
for t in targets:
    if Path(t).exists():
        shutil.rmtree(t)
        print("deleted", t)
print("done")
