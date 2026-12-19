"""Your progress through the whole lab: the answers Q1-Q16 of my_answers.py, then the output of your Part 2 job.

    python tools/check.py          Parts 1 and 2   (from the student/ folder, venv activated)
    python tools/check.py 1        Part 1 only: the answers, instant (no Spark)
    python tools/check.py 2        Part 2 only: Q14-Q16 + tools/check_part2.py (starts Spark, about 15 s)

Read-only. For each id: ✓ (right) or ✗ (wrong or not answered yet) with a hint; then "Part N: x / y checks right · …", on a new line "Part N: z% right · ✓ done | ✗ not done yet: …"
(z = right checks only), and an
overall bar. The expected answers are not printed; the explained ones are in ANSWERS.md, to open after you tried.
"""
import importlib.util
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent
try:
    sys.stdout.reconfigure(errors="replace")
except AttributeError:
    pass

# id -> (part, label, expected (or list of accepted), hint)
KEY = {
    "Q1": (1, "jobs before collect()", 0, "transformations are lazy: what starts a job?"),
    "Q2": (1, "tasks of the collect() stage", 4, "one task per partition; the shell runs local[4]"),
    "Q2b": (1, "one stage for map + filter", "b", "does a filter need rows of another partition?"),
    "Q3": (1, "stages of the word count", 2, "the stage is cut where the indentation changes (+-) in toDebugString"),
    "Q3b": (1, "most frequent word", "de", "the first row of takeOrdered"),
    "Q4": (1, "type of fetched_at", "timestamp", "status.printSchema()"),
    "Q4b": (1, "partitions of the scan", 18, "status.rdd.getNumPartitions()"),
    "Q5": (1, "rows on 2026-11-16", 58400, "the `rows` column of the day table"),
    "Q5b": (1, "polls on 2026-11-16", 287, "the `polls` column of the day table"),
    "Q6a": (1, "PushedFilters and the UDF", "b", "compare PushedFilters: [] with the Column plan"),
    "Q6b": (1, "fastest filter", ["Column", "Column expression"], "read the four timed() lines"),
    "Q6c": (1, "what Arrow / pandas change", "c", "is BatchEvalPython / ArrowEvalPython still in the plan?"),
    "Q7": (1, "distinct (station, poll)", 111600, "the second number of the 1.3 query"),
    "Q8": (1, "2nd station most often empty", 653140345, "your Q8 query, second row"),
    "Q9": (1, "Exchanges in by_hour", 3, "count `Exchange` lines in by_hour.explain()"),
    "Q10": (1, "AQEShuffleRead coalesced", "b", "how many tasks ran after each shuffle?"),
    "Q11": (1, "the 3rd run is slow", "b", "Storage tab: when was the cache filled?"),
    "Q12": (1, "join after F.broadcast", ["BroadcastHashJoin", "broadcast hash join"], "after.explain()"),
    "Q12b": (1, "default broadcast threshold (MB)", 10, "spark.conf.get('spark.sql.autoBroadcastJoinThreshold')"),
    "Q13": (1, "the join that keeps 102343591", ["left", "left join", "left outer", "left outer join", "full",
                                                  "full outer", "full outer join"], "an INNER join drops unmatched rows"),
    "Q14": (2, "stations > 15% empty both days", 5, "self-join on station_id with d2.day = d1.day + 1"),
    "Q15": (2, "emptiest hour on 2026-11-16", 9, "RANK() OVER (PARTITION BY day ORDER BY empty_pct DESC)"),
    "Q15b": (2, "one hour kept on 2026-11-17", 20, "ROW_NUMBER() instead of RANK(), and a second column in ORDER BY for the tie"),
    "Q16": (2, "unknown stations per day", 2, "WHERE NOT known_station, GROUP BY day"),
}
TITLE = {1: "Spark in Python (answers Q1-Q13)", 2: "Spark in your project (job output + Q14-Q16)"}


def load_answers():
    path = HERE / "my_answers.py"
    if not path.exists():
        return {}, "my_answers.py is missing (it comes with the lab)"
    try:
        # compiled from the source every run: no __pycache__, so an edit made in the same second
        # with the same file size is never hidden by stale bytecode (#1014)
        with open(path, encoding="utf-8") as fh:
            code = compile(fh.read(), str(path), "exec")
        mod = {"__name__": "my_answers", "__file__": str(path)}
        exec(code, mod)
        return dict(mod.get("ANSWERS", {})), None
    except Exception as exc:  # noqa: BLE001
        return {}, f"my_answers.py cannot be read ({type(exc).__name__}: {exc}): fix the line it names"


def ok(given, wanted):
    for w in (wanted if isinstance(wanted, list) else [wanted]):
        if isinstance(w, (int, float)):
            try:
                if abs(float(str(given).replace(",", "").replace("_", "")) - w) < 1e-9:
                    return True
            except ValueError:
                pass
        elif str(given).strip().strip("`'\"").lower() == w.lower():
            return True
    return False


def verdict_line(label, right, total, wrong=0, empty=0, next_step="go on"):
    """Second progress line (lab rule, Thibaut 2026-12-12): % of RIGHT checks only (wrong and not done/not reached
    are not right); ✓ done only when every check is right."""
    pct = 100 * right // total if total else 100          # floor: 99.9% never prints as 100%
    if right >= total:
        return f"{label}: {pct}% right · ✓ done, {next_step}"
    todo = []
    if wrong:
        todo.append(f"fix the {wrong} wrong check{'s' if wrong > 1 else ''} above "
                    f"(hint printed next to {'it' if wrong == 1 else 'each'})")
    if empty:
        todo.append(f"do the {empty} check{'s' if empty > 1 else ''} not done yet")
    return f"{label}: {pct}% right · ✗ not done yet: " + "; ".join(todo)


def part2_job():
    """Run tools/check_part2.py in this process; returns (right, total, wrong, not reached)."""
    spec = importlib.util.spec_from_file_location("check_part2", Path(__file__).with_name("check_part2.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    mod.main()
    return mod.RESULT


def main():
    parts = [int(sys.argv[1])] if len(sys.argv) > 1 and sys.argv[1] in ("1", "2") else [1, 2]
    answers, err = load_answers()
    if err:
        print("!!", err)
    done = total = bad = empty = 0
    for part in parts:
        print(f"\nPart {part}: {TITLE[part]}")
        p_ok = p_n = p_bad = p_empty = 0
        if part == 2:
            print("  -- your job's output (tools/check_part2.py) --")
            try:
                j_ok, j_n, j_bad, j_empty = part2_job()
            except Exception as exc:  # noqa: BLE001  (no Java, no data...: still check the answers)
                print(f"  ✗ check_part2.py could not run ({type(exc).__name__}: {exc}): python tools/check_env.py")
                j_ok, j_n, j_bad, j_empty = 0, 1, 0, 1
            p_ok, p_n, p_bad, p_empty = j_ok, j_n, j_bad, j_empty
            print("  -- your answers --")
        for qid, (p, label, wanted, hint) in KEY.items():
            if p != part:
                continue
            given = answers.get(qid)
            if given is None:
                good, why = False, "not answered yet: write it in my_answers.py"
            else:
                good = ok(given, wanted)
                why = f"{given!r} is not right. Hint: {hint}"
            print(f"  {'✓' if good else '✗'} {qid:<5} {label}" + ("  Well done" if good else f"  -> {why}"))
            p_ok, p_n = p_ok + good, p_n + 1
            p_bad += given is not None and not good
            p_empty += given is None
        print(f"  Part {part}: {p_ok} / {p_n} checks right · {p_bad} wrong, {p_empty} not done yet")
        print("  " + verdict_line(f"Part {part}", p_ok, p_n, p_bad, p_empty,
                                  "go to Part 2" if part == 1 else "the lab is finished"))
        done, total, bad, empty = done + p_ok, total + p_n, bad + p_bad, empty + p_empty
    pct = 100 * done // total if total else 0
    print(f"\nOverall: {done} / {total} checks right · {bad} wrong, {empty} not done yet "
          + "█" * (30 * pct // 100) + "░" * (30 - 30 * pct // 100))
    print(verdict_line("Overall", done, total, bad, empty,
                       "now write the explanations in your report (list at the end of LAB.md)"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
