"""Check YOUR lab: the steps your scripts ran and the answers you wrote in my_answers.py.

    python check_results.py        all parts           (Docker: lab python check_results.py)
    python check_results.py 1      Part 1 only

Read-only: it never changes your files. For each id of LAB.md it prints ✓ (right) or ✗ (wrong or not done yet)
with a one-line hint, then "Part N: x / y checks right · w wrong, e not done yet" and, on a new line,
"Part N: z% right · ✓ done" or "✗ not done yet: …" (z = right checks only), same for the overall total. ★ = optional, counted apart.
↺ = a Part 1 table given by catchup.py (you skipped Part 1 for now): not counted as correct.
Where the values come from:
  - steps that write a table (1.5, 1.6, 1.7, 2.2, 2.4, 3.3): the Parquet files under data/
  - steps that only print (1.2, 1.3, 2.3, 3.5...): data/lab_results.json, written by `record(...)` in your scripts
  - questions Q0.1 ... Q5.3: my_answers.py (the expected answers are not printed: open ANSWERS.md after you tried)
"""
import importlib.util
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from common import (AGG_EVENTS, AGG_OCCUPANCY, AGG_PROFILE, FMT_INFO, FMT_REJECTED, FMT_STATUS,  # noqa: E402
                    RESULTS)

try:
    sys.stdout.reconfigure(errors="replace")      # old Windows consoles cannot print ✓ / ✗
except AttributeError:
    pass

EXPECTED = json.loads((HERE / "checkpoints.json").read_text(encoding="utf-8"))
SCRIPT = {0: "part0_first_look.py", 1: "part1_raw_to_fmt.py", 2: "part2_fmt_to_agg.py", 3: "part3_empty_events.py",
          4: "part4_understand.py", 5: "part5_stretch.py"}
TITLE = {0: "first look", 1: "raw -> fmt", 2: "fmt -> agg", 3: "empty-station events", 4: "what did Spark do?",
         5: "stretch ★"}

# --------------------------------------------------------------------------------------------- the checks
# (part, id, label, source, optional, hint). source = ("step", key) | ("table", function name) | ("answer", key)
CHECKS = [
    (0, "Q0.1", "stations in one poll", ("answer", "Q0.1"), False, "the 2nd cell prints n_stations (F.size of the array)"),
    (0, "Q0.2", "type of data.stations", ("answer", "Q0.2"), False, "read the printSchema() output: 'array' then 'element: struct'"),
    (0, "Q0.3", "[{NULL, 17}, {8, NULL}]", ("answer", "Q0.3"), False, "look at one raw file: each element is {\"mechanical\": 6} or {\"ebike\": 5}"),
    (0, "Q0.4", "which spelling to keep", ("answer", "Q0.4"), False, "GBFS, the open standard of bike feeds, uses snake_case names"),
    (0, "Q0.5", "jobs of the whole script", ("answer", "Q0.5"), False, "LAB.md Part 0 box 'You will need': one action = at least one job, read.json infers a schema"),
    (1, "Q1.1", "extra column of the inferred schema", ("answer", "Q1.1"), False, "the first line under 'root' in the 1.1 output"),
    (1, "Q1.2", "counters with two spellings", ("answer", "Q1.2"), False, "in the 1.1 output, look for camelCase twins of snake_case fields"),
    (1, "Q1.3", "why not infer in production", ("answer", "Q1.3"), False, "LAB.md box 'Read modes'; deck slide 41 \"Common pitfalls\" (schema changes between runs)"),
    (1, "Step 1.2", "files read / unreadable files", ("step", "1.2"), False, "LAB.md box 'Read modes' (deck slide 63 \"Bad records\"): unreadable = _corrupt_record is not null"),
    (1, "Q1.4", "FAILFAST", ("answer", "Q1.4"), False, "LAB.md box 'Read modes', or run the experiment of 1.2"),
    (1, "Q1.5", "why PERMISSIVE in a lake", ("answer", "Q1.5"), False, "LAB.md box 'Read modes'"),
    (1, "Step 1.3", "rows after flatten (explode)", ("step", "1.3"), False, "one row per station per readable poll: explode(data.stations)"),
    (1, "Step 1.4", "duplicates removed", ("step", "1.4"), False, "a poll OF A STATION is identified by two columns"),
    (1, "Step 1.5", "station_information rows", ("table", "info_rows"), False, "step 1.5 is given: run Part 1 down to the end"),
    (1, "Step 1.6", "rejected rows by reason", ("table", "rejected"), False, "LAB.md box 'One reason per row': left join, then F.when in the given order"),
    (1, "Step 1.6b", "toy rows with the swapped rules", ("step", "1.6b"), False, "`swapped` = your 1.6 chain with its first two .when exchanged"),
    (1, "Q1.6", "toy row that changes reason", ("answer", "Q1.6"), False, "compare the two tables printed by 1.6b"),
    (1, "Q1.7", "rule that must come first", ("answer", "Q1.7"), False, "who fixes a station missing from the reference data? LAB.md 1.6b hint"),
    (1, "Q1.8", "why keep rejected rows", ("answer", "Q1.8"), False, "this morning's lake lesson: quarantine, never a silent drop"),
    (1, "Q1.9", "why raw is never modified", ("answer", "Q1.9"), False, "this morning's lake lesson: raw = as received, replayable"),
    (1, "Step 1.7", "fmt rows", ("table", "fmt_rows"), False, "write the VALID rows only, with mode overwrite"),
    (1, "Step 1.7", "polls and rows per date", ("table", "fmt_per_date"), False, "date = F.to_date(\"polled_at\"); partitionBy(\"date\")"),
    (1, "Step 1.7", "no duplicate (station, poll) in fmt", ("table", "fmt_no_dup"), False, "step 1.4: dropDuplicates on the right two columns"),
    (1, "Step 1.7", "column names used by Parts 2-3", ("table", "fmt_columns"), False, "name every new column with .alias(...) (LAB.md hint 1.3)"),
    (1, "Q1.10", "date= folders in fmt", ("answer", "Q1.10"), False, "open data/fmt/stationfeed/station_status in your file explorer"),
    (1, "Q1.11", "smaller on disk", ("answer", "Q1.11"), False, "compare the folder sizes (du -sh data/raw data/fmt)"),
    (2, "Step 2.1", "enriched rows (renting stations)", ("step", "2.1"), False, "inner join with info, then keep is_renting only"),
    (2, "Q2.3", "why broadcast the station table", ("answer", "Q2.3"), False, "LAB.md hint 2.1; deck slide 44 \"Join strategies\""),
    (2, "Step 2.2", "hourly occupancy rows (station x date x hour)", ("table", "occupancy_rows"), False, "groupBy(\"station_id\", \"date\", \"hour\")"),
    (2, "Step 2.3", "emptiest station and its share", ("step", "2.3"), False, "empty_share = round(avg(is_empty), 4), is_empty must be 0/1 (cast int)"),
    (2, "Step 2.4", "24 hours in the profile", ("table", "profile_hours"), False, "groupBy(\"hour\") on the enriched rows"),
    (2, "Step 2.4", "empty_share by hour (tolerance 0.001)", ("table", "profile_empty"), False, "average of is_empty per hour, renting stations only"),
    (2, "Q2.1", "hour with the most empty stations", ("answer", "Q2.1"), False, "read the 2.4 table (empty_share column)"),
    (2, "Q2.2", "the dip around 5-6 a.m.", ("answer", "Q2.2"), False, "Part 3 step 3.6 finds what happens at night"),
    (2, "Step 2.5", "SQL result identical to the DataFrame one", ("step", "2.5"), False, "same columns, same rounding, same ORDER BY ... LIMIT 10; deck slide 52 \"Spark SQL\""),
    (2, "Q2.4", "DataFrame vs SQL", ("answer", "Q2.4"), False, "deck slide 52 \"Spark SQL\"; compare top_empty.explain() and top_empty_sql.explain()"),
    (3, "Step 3.1", "rows with a previous poll (lag)", ("step", "3.1"), False, "LAB.md box 'Window functions' (deck slide 64): lag over partitionBy(station_id).orderBy(polled_at)"),
    (3, "Step 3.2", "polls with a change", ("step", "3.2"), False, "bikes != prev_bikes"),
    (3, "Step 3.3", "events by type", ("table", "events"), False, "two F.when: had bikes and now 0, had 0 and now bikes; drop the nulls"),
    (3, "Q3.3", "an event during the outage", ("answer", "Q3.3"), False, "lag() reads the previous ROW, not the previous 5 minutes"),
    (3, "Step 3.4 ★", "empty periods / average minutes", ("step", "3.4"), True, "LAB.md box 'Window functions': lead(), then (t2 - t1) in seconds / 60"),
    (3, "Step 3.5", "holes in the feed (minutes)", ("step", "3.5"), False, "one row per distinct polled_at, lag over Window.orderBy(\"polled_at\"), keep gaps > 7.5 min"),
    (3, "Q3.1", "No Partition Defined for Window", ("answer", "Q3.1"), False, "LAB.md box 'Window functions'; deck slide 41 \"Common pitfalls\" (one task runs forever)"),
    (3, "Q3.2", "the two holes of about 10 minutes", ("answer", "Q3.2"), False, "compare the times with the unreadable files of step 1.2"),
    (3, "Step 3.6 ★", "time of day of the big jumps", ("step", "3.6"), True, "F.abs(bikes - prev_bikes) >= 10, then F.date_format(\"polled_at\", \"HH:mm\")"),
    (3, "Q3.4 ★", "what happens at that time", ("answer", "Q3.4"), True, "who moves 10 bikes at once, at night?"),
    (4, "Q4.1", "what creates the Exchange", ("answer", "Q4.1"), False, "deck slides 29-30 \"Reading a plan\": Exchange hashpartitioning = rows regrouped by key"),
    (4, "Q4.2", "PushedFilters", ("answer", "Q4.2"), False, "deck slide 30 \"Reading a plan\" ('done in the reader')"),
    (4, "Q4.3", "a filter on date", ("answer", "Q4.3"), False, "deck slide 32 \"Partitioning on disk\""),
    (4, "Q4.4", "tasks reading the Parquet files", ("answer", "Q4.4"), False, "the script prints the partitions of the Parquet read; deck slide 31 \"Partitions\": 1 partition = 1 task"),
    (4, "Q4.5", "what the cache gives on the small query", ("answer", "Q4.5"), False, "compare 'with cache' with 'no cache, after', not with the 1st run; deck slide 34 \"cache() when it pays\""),
    (4, "Q4.6 ★", "why the cache pays in Q5", ("answer", "Q4.6"), True, "Jobs tab: how many jobs scan the JSON files in each round?"),
    (5, "Q5.1 ★", "JSON vs Parquet", ("answer", "Q5.1"), True, "time both on the same rows; deck slide 32 \"Partitioning on disk\" (Parquet is columnar)"),
    (5, "Q5.2 ★", "UDF node in the plan", ("answer", "Q5.2"), True, "with_udf.explain(): the node with 'Python' in its name; deck slide 41 \"Common pitfalls\""),
    (5, "Q5.3 ★", "window with the most bikes returned", ("answer", "Q5.3"), True, "LAB.md box 'a Python UDF and a time window' (Part 5): F.window(\"polled_at\", \"1 hour\")"),
]

# --------------------------------------------------------------------------------------------- reading values
_spark = None


def spark():
    global _spark
    if _spark is None:
        from common import get_spark
        _spark = get_spark("check-results")
        _spark.sparkContext.setLogLevel("ERROR")
    return _spark


def _fmt():
    return spark().read.parquet(FMT_STATUS)


def given_by_catchup(name):
    """True when the Part 1 table of this check was put there by catchup.py (marker file _CATCHUP in the folder)."""
    path = {"info_rows": FMT_INFO, "rejected": FMT_REJECTED}.get(name, FMT_STATUS if name.startswith("fmt_") else None)
    return path is not None and (Path(path) / "_CATCHUP").exists()


def table_value(name):
    """(found, value) for the checks that read a Parquet table you wrote."""
    from pyspark.sql import functions as F
    paths = {"info_rows": FMT_INFO, "rejected": FMT_REJECTED, "occupancy_rows": AGG_OCCUPANCY,
             "profile_hours": AGG_PROFILE, "profile_empty": AGG_PROFILE, "events": AGG_EVENTS}
    path = paths.get(name, FMT_STATUS)
    if not Path(path).exists():
        return False, None
    if name == "info_rows":
        return True, spark().read.parquet(FMT_INFO).count()
    if name == "rejected":
        rows = spark().read.parquet(FMT_REJECTED).groupBy("reject_reason").count().collect()
        return True, dict(sorted((str(r["reject_reason"]), r["count"]) for r in rows))
    if name == "fmt_rows":
        return True, _fmt().count()
    if name == "fmt_per_date":
        fmt = _fmt()
        if "date" not in fmt.columns:
            return True, "no `date` column"
        per = fmt.groupBy("date").agg(F.countDistinct("polled_at").alias("polls"), F.count("*").alias("rows")).collect()
        return True, dict(sorted((str(r["date"]), {"polls": r["polls"], "rows": r["rows"]}) for r in per))
    if name == "fmt_no_dup":
        fmt = _fmt()
        if not {"station_id", "polled_at"} <= set(fmt.columns):
            return True, "columns station_id / polled_at missing"
        return True, fmt.count() - fmt.dropDuplicates(["station_id", "polled_at"]).count()
    if name == "fmt_columns":
        return True, sorted({"station_id", "polled_at", "bikes", "docks", "is_renting", "date"} - set(_fmt().columns))
    if name == "occupancy_rows":
        return True, spark().read.parquet(AGG_OCCUPANCY).count()
    if name in ("profile_hours", "profile_empty"):
        rows = spark().read.parquet(AGG_PROFILE).orderBy("hour").collect()
        if name == "profile_hours":
            return True, len(rows)
        if len(rows) != 24 or "empty_share" not in rows[0].asDict():
            return True, "needs 24 rows with an empty_share column"
        wanted = EXPECTED["rhythm_empty_share_by_hour"]
        return True, max(abs((r["empty_share"] or 0) - e) for r, e in zip(rows, wanted)) < 0.001
    if name == "events":
        rows = spark().read.parquet(AGG_EVENTS).groupBy("event").count().collect()
        return True, dict(sorted((str(r["event"]), r["count"]) for r in rows))
    raise KeyError(name)


TABLE_EXPECTED = {
    "info_rows": 198, "rejected": EXPECTED["rejected"], "fmt_rows": EXPECTED["fmt_rows"],
    "fmt_per_date": EXPECTED["fmt_per_date"], "fmt_no_dup": 0, "fmt_columns": [],
    "occupancy_rows": EXPECTED["station_hours"], "profile_hours": 24, "profile_empty": True,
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
    except FileNotFoundError:
        return {}
    except ValueError:
        return {}


# --------------------------------------------------------------------------------------------- comparing
def norm_text(x):
    return str(x).strip().strip("`'\"").strip().strip("().").strip().lower()


def same(actual, wanted, tol):
    if isinstance(wanted, bool) or isinstance(actual, bool):
        return actual is wanted or str(actual).lower() == str(wanted).lower()
    if isinstance(wanted, (int, float)):
        try:
            return abs(float(actual) - wanted) <= tol
        except (TypeError, ValueError):
            return False
    if isinstance(wanted, str):
        return norm_text(actual) == norm_text(wanted)
    if isinstance(wanted, list):
        return isinstance(actual, (list, tuple)) and len(actual) == len(wanted) and all(
            same(a, w, tol) for a, w in zip(actual, wanted))
    if isinstance(wanted, dict):
        return isinstance(actual, dict) and set(actual) == set(wanted) and all(
            same(actual[k], wanted[k], tol) for k in wanted)
    return actual == wanted


TOLERANCE = {"2.3": 0.0005, "3.4": 0.1}


def answer_ok(given, wanted):
    options = wanted if isinstance(wanted, list) else [wanted]
    return any(same(given, w, 0) for w in options)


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


def run(parts):
    answers, answers_error = load_answers()
    steps = load_steps()
    if answers_error:
        print(f"!! {answers_error}")
    totals = {"ok": 0, "n": 0, "ok_star": 0, "n_star": 0, "bad": 0, "empty": 0, "given": 0}
    for part in parts:
        print(f"\nPart {part}: {TITLE[part]}   ({SCRIPT[part]})")
        ok = n = ok_star = n_star = bad = empty = n_given = 0
        for p, cid, label, (kind, key), optional, hint in CHECKS:
            if p != part:
                continue
            if kind == "answer":
                given = answers.get(key)
                if given is None:
                    good, why = False, "not answered yet: write it in my_answers.py"
                else:
                    good = answer_ok(given, EXPECTED["answers"][key])
                    why = "" if good else f"your answer {given!r} is not right"
            elif kind == "step":
                if key not in steps:
                    good, why = False, f"not done yet: run {SCRIPT[part]} down to step {key}"
                else:
                    wanted = EXPECTED["steps"][key]
                    good = same(steps[key], wanted, TOLERANCE.get(key, 0))
                    why = "" if good else f"you have {steps[key]}, expected {wanted}"
            elif given_by_catchup(key):
                good, why = None, "given by catchup.py (reference tables), not by your code: run part1_raw_to_fmt.py to write yours"
            else:
                try:
                    found, value = table_value(key)
                except Exception as exc:                        # a broken table: say it, go on with the others
                    found, value = True, f"cannot read it ({type(exc).__name__})"
                if not found:
                    good, why = False, f"not done yet: the table of this step is not written (run {SCRIPT[part]})"
                else:
                    wanted = TABLE_EXPECTED[key]
                    good = same(value, wanted, 0)
                    why = "" if good else f"you have {value}, expected {wanted}"
            mark = "↺" if good is None else "✓" if good else "✗"
            line = f"  {mark} {cid:<11} {label}"
            if good is None:
                line += f": {why}"
                good = False                                    # a given table is not counted as yours
            elif not good:
                line += f": {why} · hint: {hint}"
            print(line)
            if optional:
                n_star += 1
                ok_star += good
            else:
                n += 1
                ok += good
                if "↺" in mark:
                    n_given += 1
                elif not good and why.startswith("not "):            # not done yet / not answered yet
                    empty += 1
                elif not good:
                    bad += 1
        star = f" · ★ optional: {ok_star} / {n_star}" if n_star else ""
        if n:
            print(f"  Part {part}: {ok} / {n} checks right · {bad} wrong, {empty} not done yet"
                  + (f", {n_given} given by the catch-up" if n_given else "") + star)
            nxt = f"go to Part {part + 1}" if part + 1 in SCRIPT else "core lab finished: try the ★ ones"
            print("  " + verdict_line(f"Part {part}", ok, n, bad, empty, n_given, nxt))
        else:
            print(f"  Part {part}: optional part{star}")
        totals["ok"] += ok
        totals["n"] += n
        totals["bad"] += bad
        totals["empty"] += empty
        totals["given"] += n_given
        totals["ok_star"] += ok_star
        totals["n_star"] += n_star
    if len(parts) > 1:
        t = totals
        print("\n" + "-" * 78)
        print(f"Overall: {t['ok']} / {t['n']} checks right · {t['bad']} wrong, {t['empty']} not done yet"
              + (f", {t['given']} given by the catch-up" if t["given"] else "")
              + f" · ★ optional: {t['ok_star']} / {t['n_star']}")
        print(verdict_line("Overall", t["ok"], t["n"], t["bad"], t["empty"], t["given"],
                           "the core lab is finished: compare your reasoning with ANSWERS.md, then try the ★ ones"))
        if t["ok"] != t["n"]:
            print("✗ = wrong or not done yet. Fix the first ✗ of the part you are on; stuck for 5 minutes: hint, then "
                  "ANSWERS.md (open it after you tried), then the teacher.")
        print("-" * 78)
    if _spark is not None:
        _spark.stop()


if __name__ == "__main__":
    args = [a for a in sys.argv[1:] if a.strip()]
    if args and (len(args) != 1 or not args[0].isdigit() or int(args[0]) not in SCRIPT):
        sys.exit("usage: python check_results.py [0-5]")
    run([int(args[0])] if args else sorted(SCRIPT))
