"""Catch up: start Part 2, 3, 4 or 5 even if your Part 1 is not finished.

    python catchup.py 2          (or 3, 4, 5; Docker: lab python catchup.py 2)
    python catchup.py 2 --yes    no question asked (Google Colab, scripts)

Parts 2-5 read the fmt layer that Part 1 writes (data/fmt/stationfeed/...). This script puts there the fmt layer of
the REFERENCE Part 1 (Parquet files only, from catchup/part1-fmt.zip), so you can go on with the next part now and come
back to Part 1 later.
  * It asks before changing anything. Your own fmt tables are never deleted: they are MOVED to
    data/_before_catchup_<time>/ first. data/raw (the dataset), your scripts and my_answers.py are never touched.
  * check_results.py then shows the Part 1 tables as "↺ given by catchup.py", not as yours (not counted as correct).
    Run part1_raw_to_fmt.py again whenever you want: it overwrites the given tables with yours.
  * Part 3 and Part 4 only need Part 1 (not Part 2), so `catchup.py 3` gives the same tables as `catchup.py 2`.
Python standard library only: no Spark start, a few seconds.
"""
import os
import shutil
import sys
import zipfile
from datetime import datetime
from pathlib import Path

try:
    sys.stdout.reconfigure(errors="replace")      # a Windows terminal with an old code page, or output sent to a
except AttributeError:                            # file, cannot print the circle arrow: print "?" instead of crashing
    pass

HERE = Path(__file__).resolve().parent
DATA = Path(os.environ.get("VELIB_DATA", HERE / "data"))          # same rule as common.py
ZIP = HERE / "catchup" / "part1-fmt.zip"
TABLES = ["fmt/stationfeed/station_status", "fmt/stationfeed/station_status_rejected",
          "fmt/stationfeed/station_information"]
MARKER = "_CATCHUP"          # Spark skips files whose name starts with "_": the tables stay readable
NEEDS = {2: "Part 1", 3: "Part 1", 4: "Part 1", 5: "Part 1"}


def state():
    """'yours' (all tables written by your Part 1), 'given' (a previous catch-up), 'partial' or 'missing'."""
    done = [(DATA / t / "_SUCCESS").exists() for t in TABLES]
    if not any((DATA / t).exists() for t in TABLES):
        return "missing"
    if not all(done):
        return "partial"
    return "given" if any((DATA / t / MARKER).exists() for t in TABLES) else "yours"


def ask(question: str, yes: bool, env_ok: bool = True) -> bool:
    if yes or (env_ok and os.environ.get("LAB_CATCHUP", "").lower() in ("1", "y", "yes")):
        return True
    if not sys.stdin or not sys.stdin.isatty():
        print(f"{question} -> no terminal to answer: " + ("run it again with --yes (or LAB_CATCHUP=yes)." if env_ok else "no."))
        return False
    try:
        return input(f"{question} [y/N] ").strip().lower() in ("y", "yes", "o", "oui")
    except EOFError:
        return False


def catch_up(part: int, yes: bool = False) -> bool:
    """Put the reference fmt layer in data/ after asking. True if the tables are there afterwards."""
    if not ZIP.exists():
        print(f"catchup: {ZIP.name} is missing from the catchup/ folder of the kit: ask the teacher.")
        return False
    if not (DATA / "raw").exists():
        print(f"catchup: {DATA / 'raw'} is missing: unzip the dataset first (LAB.md, Setup).")
        return False
    now = state()
    if now == "yours":
        print(f"Your Part 1 tables are all in {DATA / 'fmt'}: you can start Part {part} now (nothing to catch up).")
        if not ask("Replace them anyway with the reference tables (yours are moved, not deleted)?", False, env_ok=False):
            return True
    elif now == "given":
        print(f"The reference Part 1 tables are already in {DATA / 'fmt'}: start Part {part}.")
        return True
    else:
        print(f"Catch-up for Part {part}: it needs the fmt layer of {NEEDS[part]}, which is "
              f"{'incomplete' if now == 'partial' else 'not there'} in {DATA / 'fmt'}.")
    if now != "yours" and not ask(f"Put the reference Part 1 tables (fmt layer, Parquet only) in {DATA / 'fmt'}?", yes):
        print("Nothing changed.")
        return False
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    moved = []
    for t in TABLES:
        src = DATA / t
        if src.exists():
            dst = DATA / f"_before_catchup_{stamp}" / t
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(str(src), str(dst))
            moved.append(t)
    if moved:
        print(f"  your previous tables were moved to {DATA / ('_before_catchup_' + stamp)} ({len(moved)} folder(s))")
    with zipfile.ZipFile(ZIP) as z:
        for name in z.namelist():
            if not name.startswith("fmt/") or ".." in Path(name).parts:
                continue
            target = DATA / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(z.read(name))
    for t in TABLES:
        (DATA / t / MARKER).write_text("Given by catchup.py (reference Part 1). Run part1_raw_to_fmt.py to write "
                                       "your own: it replaces this folder.\n", encoding="utf-8")
    print(f"  done: {', '.join(t.split('/')[-1] for t in TABLES)} are in {DATA / 'fmt/stationfeed'}")
    print(f"  next: python {['', '', 'part2_fmt_to_agg.py', 'part3_empty_events.py', 'part4_understand.py', 'part5_stretch.py'][part]}"
          f"   (check_results.py shows the Part 1 tables as '↺ given by catchup.py')")
    return True


if __name__ == "__main__":
    args = [a for a in sys.argv[1:] if a not in ("--yes", "-y")]
    if len(args) != 1 or not args[0].isdigit() or int(args[0]) not in NEEDS:
        sys.exit("usage: python catchup.py 2|3|4|5 [--yes]   (the part you want to start)")
    sys.exit(0 if catch_up(int(args[0]), yes=len(args) != len(sys.argv) - 1) else 1)
