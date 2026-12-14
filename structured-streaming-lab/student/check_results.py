"""Check YOUR lab: the tables your queries wrote, the steps your scripts recorded and the answers in my_answers.py.

    python check_results.py        every part
    python check_results.py 1      Part 1 only (0-4)
    python check_results.py --no-memory   the current state only (see "Memory" below)

Read-only: it never changes your files, the topics or the checkpoints. For each step and question of LAB.md it prints
✓ (right) or ✗ (wrong or not done yet) with a one-line hint, then "Part N: x / y checks right · w wrong, e not done yet" and, on a new
line, "Part N: z% right · ✓ done" or "✗ not done yet: …" (z = right checks only); same two lines for the whole lab.
★ = optional, counted apart. ↺ = a table given by catchup.py or the Rodez jump.py (it carries a _CATCHUP
marker, not your code): shown, not counted as done.
Where the values come from:
  - steps that write a table (1.2-1.6, 2.2, 2.3, 3.3, 4.3): the Parquet files under data/stream/
  - steps that only print (0.1, 0.2, 2.4, 3.1, 4.1, 4.2, 4.5): data/lab_results.json, written by the given record(...)
  - questions Q0.1 ... Q4.1: my_answers.py, compared with answer_key.json (explained answers: ANSWERS.md)
Memory: a later step must not undo an earlier ✓. Part 4 starts with reset.py part1, the Q2.3 experiment empties the
hourly table, catchup.py 2 replaces fmt: so every step that reads a table or a recorded result is remembered the
first time it is right (data/.check_progress.json, the only file this script writes) and stays ✓ ("done earlier").
Exception: a remembered Part 2 step needs the withWatermark(...) line back in part2_windows.py.
The questions are never remembered (my_answers.py is always read as it is now). --no-memory = current state only.
"""
import importlib.util
import json
import os
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from common import AGG_EVENTS, AGG_OCCUPANCY, DATA, FMT_REJECTED, FMT_STATUS, RESULTS  # noqa: E402

try:
    sys.stdout.reconfigure(errors="replace")      # old Windows consoles cannot print ✓ / ✗
except AttributeError:
    pass

_COLOUR = sys.stdout.isatty() and not os.environ.get("NO_COLOR")


def _c(code, s):
    return f"\033[{code}m{s}\033[0m" if _COLOUR else str(s)


def green(s): return _c("32", s)       # noqa: E704
def red(s): return _c("31", s)         # noqa: E704
def yellow(s): return _c("33", s)      # noqa: E704
def bold(s): return _c("1", s)         # noqa: E704
def dim(s): return _c("2", s)          # noqa: E704


EXPECTED = json.loads((HERE / "checkpoints.json").read_text(encoding="utf-8"))
KEY = json.loads((HERE / "answer_key.json").read_text(encoding="utf-8"))["answers"]
SCRIPT = {0: "part0_first_look.py", 1: "part1_kafka_to_fmt.py", 2: "part2_windows.py",
          3: "part3_empty_events_state.py", 4: "part1_kafka_to_fmt.py with CRASH_AFTER"}
TITLE = {0: "first look", 1: "Kafka -> fmt", 2: "windows and output modes", 3: "state per station",
         4: "crash and restart"}
FMT_TYPES = {"station_id": "bigint", "polled_at": "timestamp", "bikes": "int", "docks": "int",
             "is_renting": "boolean", "date": "date"}
OCC_COLUMNS = ["station_id", "hour_start", "polls", "avg_fill_rate", "min_bikes", "empty_polls"]
WELL_DONE = ["Well done", "Right", "Exactly", "Good", "Spot on", "Yes"]

# (part, id, label, (kind, key), optional, hint)   kind = step | table | answer
CHECKS = [
    (0, "Step 0.1", "messages read in batch from velib-stations", ("step", "0.1"), False,
     "python fill_topic.py fills the topic (114 000 messages), then run part0_first_look.py again"),
    (0, "Step 0.2", "live messages read by the stream", ("step", "0.2"), False,
     "2nd terminal: python live_producer.py, started AFTER part0 printed 'Streaming: ...' (LAB.md 0.2)"),
    (0, "Q0.1", "what to do with the binary value", ("answer", "Q0.1"), False, "LAB.md box 'A Kafka record in Spark'"),
    (0, "Q0.2", "event time column", ("answer", "Q0.2"), False, "compare `timestamp` and `polled_at` in the 0.1 output"),
    (0, "Q0.3", "the polled_at that counts 400", ("answer", "Q0.3"), False, "read the console tables of terminal 1; write it as \"HH:MM\""),
    (0, "Q0.4", "where the extra 200 come from", ("answer", "Q0.4"), False, "list data/raw/stationfeed/station_status/20261116: one file name ends with _retry"),
    (0, "Q0.5", "the step that removes them", ("answer", "Q0.5"), False, "LAB.md Part 1 table: which step deduplicates?"),
    (0, "Q0.6", "startingOffsets=latest", ("answer", "Q0.6"), False, "LAB.md box 'Where a stream starts'"),
    (1, "Step 1.2", "fmt columns and types", ("table", "fmt_types"), False,
     "1.2: names station_id, polled_at, bikes, docks, is_renting; .cast(\"long\"), F.to_timestamp, == 1"),
    (1, "Step 1.3", "no duplicate (station_id, polled_at) in fmt", ("table", "fmt_no_dup"), False,
     "1.3: withWatermark(\"polled_at\", \"10 minutes\").dropDuplicates([...the 2 columns...])"),
    (1, "Step 1.4", "fmt holds valid rows only", ("table", "fmt_invalid"), False,
     "1.4: valid = rows whose reject_reason is null (LAB.md box 'One reason per row')"),
    (1, "Step 1.5", "fmt rows", ("table", "fmt_rows"), False,
     "fewer? python reset.py part1 and run again; more? see Step 1.3; a date of today? polled_at, not timestamp"),
    (1, "Step 1.5", "polls and rows per date", ("table", "fmt_per_date"), False, "date = F.to_date(\"polled_at\") (given in 1.5)"),
    (1, "Step 1.6 ★", "rejected rows by reason", ("table", "rejected"), True,
     "copy the query of 1.5: path FMT_REJECTED, checkpoint(\"part1_rejected\"), no partitionBy, no repartition"),
    (1, "Q1.1", "micro-batches with data", ("answer", "Q1.1"), False, "count the [fmt] batch lines with input rows > 0"),
    (1, "Q1.2", "why the job stops", ("answer", "Q1.2"), False, "LAB.md box 'Triggers'"),
    (1, "Q1.3", "a year without a watermark", ("answer", "Q1.3"), False, "LAB.md box 'Watermark'"),
    (1, "Q1.4", "one checkpoint per query", ("answer", "Q1.4"), False, "LAB.md box 'Checkpoint'"),
    (2, "Step 2.2", "hourly table columns", ("table", "occ_columns"), False,
     "2.2: .select(\"station_id\", F.col(\"w.start\").alias(\"hour_start\"), \"polls\", ...) with these names"),
    (2, "Step 2.3", "station-hours written", ("table", "occ_rows"), False,
     "a watermark BEFORE the groupBy; changed the code? python reset.py part2"),
    (2, "Step 2.3", "polls in the written windows", ("table", "occ_polls"), False, "polls = F.count(\"*\")"),
    (2, "Step 2.3", "last hour written", ("table", "occ_last"), False, "the window must be on polled_at (event time)"),
    (2, "Step 2.4", "daily rhythm: 24 hours, empty_share (±0.001)", ("step", "2.4"), False,
     "groupBy(F.hour(\"polled_at\").alias(\"hour\")), F.round(F.avg(\"is_empty\"), 4).alias(\"empty_share\"); "
     "0 rows recorded? python reset.py part2, then run the part again"),
    (2, "Q2.1", "the missing hour", ("answer", "Q2.1"), False, "last hour written + 1 hour; write it as \"HH:MM\""),
    (2, "Q2.2", "why it never comes out", ("answer", "Q2.2"), False, "LAB.md box 'Watermark': when is a window closed?"),
    (2, "Q2.3", "append without a watermark", ("answer", "Q2.3"), False, "try it: comment out withWatermark, python reset.py part2, run, look at the station-hours"),
    (2, "Q2.4", "busiest empty hour", ("answer", "Q2.4"), False, "read the rhythm table printed by 2.4"),
    (2, "Q2.5", "complete vs append", ("answer", "Q2.5"), False, "LAB.md box 'Output modes'"),
    (3, "Step 3.1", "lag() refused on a stream", ("step", "3.1"), False, "run part3 down to the end: 3.1 is given"),
    (3, "Step 3.3", "events by type", ("table", "events"), False,
     "3.2: two conditions (was_empty is not None, is_empty != was_empty); changed it? python reset.py part3"),
    (3, "Q3.1", "why lag() is refused", ("answer", "Q3.1"), False, "LAB.md box 'State'"),
    (3, "Q3.2", "no event on the first poll", ("answer", "Q3.2"), False, "what is was_empty the first time?"),
    (3, "Q3.3", "state after a restart", ("answer", "Q3.3"), False, "look in data/stream/_checkpoints/part3_events/state"),
    (3, "Q3.4", "millions of silent keys", ("answer", "Q3.4"), False, "LAB.md box 'State' (last line)"),
    (3, "Q3.5 ★", "a late duplicate", ("answer", "Q3.5"), True, "detect() compares a row with the state, whatever its time"),
    (4, "Step 4.1", "simulated crash (CRASH_AFTER=5)", ("step", "4.crash"), False,
     "python reset.py part1, then CRASH_AFTER=5 python part1_kafka_to_fmt.py (LAB.md Part 4)"),
    (4, "Step 4.2", "restart resumed after batch 0", ("step", "4.resume"), False,
     "after the crash, run python part1_kafka_to_fmt.py WITHOUT reset"),
    (4, "Step 4.3", "exact result after the restart", ("table", "fmt_exact"), False,
     "fmt rows and no duplicate after the restart; if it fails: python reset.py part1 and do Part 4 again"),
    (4, "Q4.1", "why exact, no loss, no duplicate", ("answer", "Q4.1"), False, "LAB.md box 'Checkpoint'"),
    (4, "Step 4.5 ★", "crash before the commit: batch N re-run", ("step", "4.replayed_rows"), True,
     "LAB.md Part 4 ★: CRASH_AFTER=6, python crash_before_commit.py, then the restart"),
]
STEP_EXPECTED = {
    "0.1": EXPECTED["messages_in_topic"],
    "0.2": ">=200",
    "2.4": "rhythm",
    "3.1": "any",
    "4.crash": ">=1",
    "4.resume": ">=1",
    "4.replayed_rows": 0,
}

# ------------------------------------------------------------------------------------------------ reading values
_spark = None


def spark():
    global _spark
    if _spark is None:
        from common import get_spark
        _spark = get_spark("check-results")
        _spark.sparkContext.setLogLevel("ERROR")
    return _spark


def has_data(path):
    return Path(path).exists() and any(Path(path).rglob("*.parquet"))


def table_path(name):
    """Folder of the table a check reads."""
    return {"rejected": FMT_REJECTED, "events": AGG_EVENTS}.get(name, AGG_OCCUPANCY if name.startswith("occ_") else FMT_STATUS)


# the part whose reset makes the student write a table again (reset.py part1 also clears the rejected table)
RESET_PART = {FMT_STATUS: "part1", FMT_REJECTED: "part1", AGG_OCCUPANCY: "part2", AGG_EVENTS: "part3"}


def by_catchup(name):
    """True when the table this check reads carries the _CATCHUP marker (catchup.py 2 or the Rodez jump.py S2/S3)."""
    return (Path(table_path(name)) / "_CATCHUP").exists()


def table_value(name):
    """(found, value) of a check that reads a table you wrote."""
    from pyspark.sql import functions as F
    path = table_path(name)
    if not has_data(path):
        return False, None
    df = spark().read.parquet(path)
    if name == "fmt_types":
        types = dict(df.dtypes)
        wrong = {c: types.get(c, "missing") for c, t in FMT_TYPES.items() if types.get(c) != t}
        return True, wrong or "ok"
    if name in ("fmt_no_dup", "fmt_exact", "fmt_invalid") and not {"station_id", "polled_at"} <= set(df.columns):
        return True, "columns station_id / polled_at missing"
    if name == "fmt_no_dup":
        return True, df.count() - df.dropDuplicates(["station_id", "polled_at"]).count()
    if name == "fmt_invalid":
        from common import load_station_info
        if not {"bikes", "docks"} <= set(df.columns):
            return True, "columns bikes / docks missing"
        info = load_station_info(spark()).select("station_id", "capacity")
        bad = (df.join(F.broadcast(info), "station_id", "left")
               .filter(F.col("capacity").isNull() | (F.col("bikes") < 0) | (F.col("docks") < 0)
                       | (F.col("bikes") > F.col("capacity"))).count())
        return True, bad
    if name == "fmt_rows":
        return True, df.count()
    if name == "fmt_per_date":
        if "date" not in df.columns:
            return True, "no `date` column"
        per = df.filter(F.col("date").isNotNull()).groupBy("date").agg(
            F.countDistinct("polled_at").alias("polls"), F.count("*").alias("rows")).collect()
        return True, dict(sorted((str(r["date"]), {"polls": r["polls"], "rows": r["rows"]}) for r in per))
    if name == "fmt_exact":
        if "4.resume" not in load_steps():
            return False, None
        n = df.count()
        return True, "ok" if n == EXPECTED["fmt_rows"] and n == df.dropDuplicates(["station_id", "polled_at"]).count() \
            else f"{n} rows"
    if name == "rejected":
        if "reject_reason" not in df.columns:
            return True, "no reject_reason column"
        return True, dict(sorted((str(r["reject_reason"]), r["count"]) for r in df.groupBy("reject_reason").count().collect()))
    if name == "occ_columns":
        return True, [c for c in OCC_COLUMNS if c not in df.columns] or "ok"
    if name == "occ_rows":
        return True, df.count()
    if name == "occ_polls":
        return True, df.agg(F.sum("polls")).first()[0] if "polls" in df.columns else "no polls column"
    if name == "occ_last":
        if "hour_start" not in df.columns:
            return True, "no hour_start column"
        # date_format uses the session time zone (Europe/Paris), not the time zone of this computer
        return True, df.agg(F.date_format(F.max("hour_start"), "yyyy-MM-dd HH:mm:ss")).first()[0]
    if name == "events":
        if "event" not in df.columns:
            return True, "no event column"
        return True, dict(sorted((str(r["event"]), r["count"]) for r in df.groupBy("event").count().collect()))
    raise KeyError(name)


TABLE_EXPECTED = {
    "fmt_types": "ok", "fmt_no_dup": 0, "fmt_invalid": 0, "fmt_rows": EXPECTED["fmt_rows"],
    "fmt_per_date": EXPECTED["fmt_per_date"], "fmt_exact": "ok", "rejected": EXPECTED["rejected"],
    "occ_columns": "ok", "occ_rows": EXPECTED["station_hours_written"],
    "occ_polls": EXPECTED["polls_in_written_windows"], "occ_last": EXPECTED["last_hour_written"],
    "events": EXPECTED["events"],
}


def load_answers():
    path = HERE / "my_answers.py"
    if not path.exists():
        return {}, "my_answers.py is missing (it comes with the lab: get it again from the kit)"
    try:
        # compiled from the source every run: no __pycache__, so an edit made in the same second
        # with the same file size is never hidden by stale bytecode (#1014)
        with open(path, encoding="utf-8") as fh:
            code = compile(fh.read(), str(path), "exec")
        mod = {"__name__": "my_answers", "__file__": str(path)}
        exec(code, mod)
        return dict(mod.get("ANSWERS", {})), None
    except Exception as exc:                                    # a typo in the file must not hide the other checks
        return {}, f"my_answers.py cannot be read ({type(exc).__name__}: {exc}): fix the line it names"


def load_steps():
    try:
        return json.loads(RESULTS.read_text(encoding="utf-8"))
    except (FileNotFoundError, ValueError):
        return {}


# ------------------------------------------------------------------------------------------------ comparing
def norm(x):
    return str(x).strip().strip("`'\"").strip().strip("().").strip().lower()


def answer_ok(given, wanted):
    for w in (wanted if isinstance(wanted, list) else [wanted]):
        if isinstance(w, (int, float)) and not isinstance(given, bool):
            try:
                if abs(float(given) - w) < 1e-9:
                    return True
            except (TypeError, ValueError):
                pass
        elif norm(given) == norm(w):
            return True
    return False


def step_ok(key, value):
    rule = STEP_EXPECTED[key]
    if rule == "any":
        return value not in (None, "", []), ""
    if rule == ">=1":
        return isinstance(value, int) and value >= 1, f"you have {value}"
    if rule == ">=200":
        n = value.get("messages", 0) if isinstance(value, dict) else 0
        return n >= 200, f"the stream read {n} live messages"
    if rule == "rhythm":
        wanted = EXPECTED["rhythm_empty_share_by_hour"]
        if not isinstance(value, list) or len(value) != 24 or any("empty_share" not in r for r in value):
            return False, f"{len(value) if isinstance(value, list) else 0} rows with an empty_share column, expected 24"
        bad = [r.get("hour") for r, w in zip(value, wanted) if r["empty_share"] is None or abs(r["empty_share"] - w) > 0.001]
        return not bad, f"empty_share differs at hour(s) {bad[:5]}"
    return value == rule, f"you have {value}, expected {rule}"


def _n(count, word):
    return f"{count} {word}" + ("" if count == 1 else "s")


def verdict_line(label, right, total, wrong=0, empty=0, given=0, next_step="go on"):
    """Second progress line (lab rule, Thibaut 2026-12-12): the % counts RIGHT checks only (wrong, not done and
    given by a catch-up are not right) and says ✓ done only when every check is right."""
    pct = 100 * right // total if total else 100          # floor: 99.9% never prints as 100%
    if right >= total:
        return f"{label}: {pct}% right · ✓ done, {next_step}"
    todo = []
    if wrong:
        todo.append(f"fix the {_n(wrong, 'wrong check')} above (hint printed next to {'it' if wrong == 1 else 'each'})")
    if empty:
        todo.append(f"do the {_n(empty, 'check')} not done yet")
    if given:
        todo.append(f"redo the {_n(given, 'step')} given by the catch-up (↺) with your own code")
    rest = total - right - wrong - empty - given
    if rest > 0:
        todo.append(f"fix the {_n(rest, 'other check')} marked ✗ above")
    return f"{label}: {pct}% right · ✗ not done yet: " + "; ".join(todo)


# ------------------------------------------------------------------------------------------------ memory (#1098)
MEMORY_FILE = DATA / ".check_progress.json"   # steps right once stay ✓ after a later reset / experiment / catch-up
NO_MEMORY = False


def load_memory():
    if NO_MEMORY:
        return {}
    try:
        m = json.loads(MEMORY_FILE.read_text(encoding="utf-8"))
        return m if isinstance(m, dict) else {}
    except (FileNotFoundError, ValueError, OSError):
        return {}


def save_memory(memory):
    """Best effort: a read-only folder only means no memory, never a crash."""
    try:
        MEMORY_FILE.parent.mkdir(parents=True, exist_ok=True)
        MEMORY_FILE.write_text(json.dumps(memory, indent=1, sort_keys=True), encoding="utf-8")
    except OSError:
        pass


def watermark_in_code():
    """True when part2_windows.py has a withWatermark(...) call outside a comment (the Q2.3 experiment removes it)."""
    try:
        lines = (HERE / "part2_windows.py").read_text(encoding="utf-8").splitlines()
    except OSError:
        return True
    return any("withWatermark(" in ln.split("#", 1)[0] for ln in lines)


def run(parts):
    import time
    answers, answers_error = load_answers()
    steps = load_steps()
    memory = load_memory()
    memory_changed = False
    if answers_error:
        print(red(f"!! {answers_error}"))
    tot = {"ok": 0, "n": 0, "ok_star": 0, "n_star": 0, "bad": 0, "empty": 0, "given": 0}
    per_part = {}
    for part in parts:
        print(bold(f"\nPart {part}: {TITLE[part]}") + dim(f"   ({SCRIPT[part]})"))
        ok = n = ok_star = n_star = bad = empty = n_given = 0
        for i, (p, cid, label, (kind, key), optional, hint) in enumerate(CHECKS):
            if p != part:
                continue
            given_by_catchup = False
            mkey = f"{cid} {label}"
            if kind == "answer":
                given = answers.get(key)
                if given is None:
                    good, why = False, "not answered yet: write it in my_answers.py"
                else:
                    good = answer_ok(given, KEY[key])
                    why = "" if good else f"your answer {given!r} is not right"
            elif kind == "step":
                if key not in steps:
                    good, why = False, "not done yet"
                else:
                    good, why = step_ok(key, steps[key])
            elif mkey in memory and by_catchup(key):
                good, why = True, ""
            elif by_catchup(key):
                good, given_by_catchup = False, True
                redo = RESET_PART[table_path(key)]
                why = (f"given by catchup.py / jump.py, not by your code: python reset.py {redo}, "
                       f"then run Part {redo[-1]} yourself")
            else:
                try:
                    found, value = table_value(key)
                except Exception as exc:                        # a broken table: say it, go on with the others
                    found, value = True, f"cannot read it ({type(exc).__name__}: {str(exc).splitlines()[0][:80]})"
                if not found:
                    good, why = False, "not done yet: its table is not written"
                else:
                    good = value == TABLE_EXPECTED[key]
                    why = "" if good else f"you have {value}, expected {TABLE_EXPECTED[key]}"
            earlier = None
            if kind != "answer" and not given_by_catchup and not NO_MEMORY:
                if good and mkey not in memory and not (kind == "table" and by_catchup(key)):
                    memory[mkey] = {"first_right": time.strftime("%Y-%m-%d %H:%M")}
                    memory_changed = True
                elif mkey in memory and (not good or (kind == "table" and by_catchup(key))):
                    if part == 2 and not watermark_in_code():
                        good = False
                        why = ("done earlier, but the withWatermark(...) line is still commented out in "
                               "part2_windows.py (Q2.3 experiment): put it back, python reset.py part2, run Part 2")
                    else:
                        good, earlier = True, memory[mkey].get("first_right", "?")
            if earlier:
                line = (f"  {green('✓')} {cid:<11} {label}  " + green("done earlier") +
                        dim(f" ({earlier}), kept ✓: a later step (Part 4 reset, Q2.3 experiment, catch-up) changed "
                            f"it, nothing to do here (--no-memory = current state only)"))
            elif given_by_catchup:
                line = f"  {yellow('↺')} {cid:<11} {label}: {dim(why)}"
            elif good:
                line = f"  {green('✓')} {cid:<11} {label}  " + green(WELL_DONE[i % len(WELL_DONE)] + "!")
            else:
                line = f"  {red('✗')} {cid:<11} {label}: {why}" + (" · " if why else "") + dim(f"hint: {hint}")
            print(line)
            if optional:
                n_star += 1
                ok_star += bool(good)
            else:
                n += 1
                ok += bool(good)
                if given_by_catchup:
                    n_given += 1
                elif not good and why.startswith("not "):            # not done yet / not answered yet
                    empty += 1
                elif not good:
                    bad += 1
        star = f" · ★ optional: {ok_star} / {n_star}" if n_star else ""
        extra = f", {n_given} given by the catch-up" if n_given else ""
        print(bold(f"  Part {part}: {ok} / {n} checks right · {bad} wrong, {empty} not done yet{extra}") + star)
        nxt = f"go to Part {part + 1}" if part + 1 in SCRIPT else "core lab finished: try the ★ ones"
        line = verdict_line(f"Part {part}", ok, n, bad, empty, n_given, nxt)
        print("  " + (green(line) if ok == n else bold(line)))
        per_part[part] = ok == n
        for k in tot:
            tot[k] += {"ok": ok, "n": n, "ok_star": ok_star, "n_star": n_star,
                       "bad": bad, "empty": empty, "given": n_given}[k]
    if len(parts) > 1:
        pct = 100 * tot["ok"] // tot["n"] if tot["n"] else 0
        full = 24 * pct // 100                                   # the bar fills with right checks only
        done = " ".join(str(p) for p, v in per_part.items() if v) or "none yet"
        print("\n" + "-" * 78)
        extra = f", {tot['given']} given by the catch-up" if tot["given"] else ""
        print(bold("Whole lab ") + green("█" * full) + dim("░" * (24 - full))
              + f"  {tot['ok']} / {tot['n']} checks right · {tot['bad']} wrong, {tot['empty']} not done yet{extra}"
              + f" · ★ optional: {tot['ok_star']} / {tot['n_star']}   parts complete: {done}")
        line = verdict_line("Whole lab", tot["ok"], tot["n"], tot["bad"], tot["empty"], tot["given"],
                            "every core step and question is right: compare your reasoning with ANSWERS.md, "
                            "then try the ★ ones")
        print(green(line) if tot["ok"] == tot["n"] else bold(line))
        if tot["ok"] != tot["n"]:
            print("✗ = wrong or not done yet. Fix the first ✗ of the part you are on; stuck for 5 minutes: the hint in "
                  "LAB.md, then ANSWERS.md (open it after you tried), then the teacher.")
        print("-" * 78)
    if memory_changed:
        save_memory(memory)
    if _spark is not None:
        _spark.stop()


if __name__ == "__main__":
    args = [a for a in sys.argv[1:] if a.strip()]
    if "--no-memory" in args:
        NO_MEMORY = True
        args.remove("--no-memory")
    if args and (len(args) != 1 or not args[0].isdigit() or int(args[0]) not in SCRIPT):
        sys.exit("usage: python check_results.py [0-4] [--no-memory]")
    run([int(args[0])] if args else sorted(SCRIPT))
