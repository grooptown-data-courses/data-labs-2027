"""Check YOUR dbt lab: every step and every question of LAB.md, with a ✓ or a ✗ and a hint.

    python ../check.py            from velib_dbt/ (all parts)        or, from student/:  python check.py
    python ../check.py 2          Part 2 only (0, 1, 2, 3 or 4)
    python ../check.py --target bigquery    if your teacher runs the lab on BigQuery (LAB.md 0.6)

Read-only for your work: it never changes your .sql/.yml files or your warehouse. It reads
  - your warehouse velib.duckdb (table counts, the Day 1 numbers), opened READ-ONLY;
  - what dbt left in velib_dbt/: target/manifest.json (your models, tests, contract, unit test),
    target/compiled/ (it runs the compiled SQL of your tests on the warehouse), logs/dbt.log (PASS / WARN / FAIL);
  - your answers to the questions in my_answers.py (the expected answers are not printed: open ANSWERS.md after
    you tried).
It ends each part with "Part N: x / y checks right · n ✗" and, on a new line, "Part N: z% right · ✓ done" or
"✗ not done yet: …" (z = right checks only), then the same two lines overall (Parts 0-3; Part 4 is counted apart).
It writes ONE small file, velib_dbt/.check_progress.json: the Part 4 checkpoints that depend on the live batches
(4.1 counts, 4.1 WARN, 4.2 snapshot) are remembered the first time they are right, and stay ✓ ("done earlier")
after the later experiments (4.1 b, 4.3 --hours-ago, reset --all) that rebuild the live tables. Delete that file,
or add --no-memory, to see only the current state.
If it says the database is locked: dbt is running, or a tool opened velib.duckdb for writing. Wait or close it.
"""
import importlib.util
import json
import os
import re
import shutil
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ARGS = sys.argv[1:]
STRICT = "--strict" in ARGS                  # teacher tools: exit 1 when a non-optional check fails
ANSWERS_FILE = HERE / "my_answers.py"
if "--answers" in ARGS:                      # teacher tools: check another answers file (solutions/my_answers.py)
    i = ARGS.index("--answers")
    ANSWERS_FILE = Path(ARGS[i + 1]).resolve()
    del ARGS[i:i + 2]
NO_MEMORY = "--no-memory" in ARGS          # teacher tools / curious students: ignore Part 4 checkpoints done earlier
TARGET = "bigquery" if "bigquery" in ARGS else "duckdb"
PARTS = {int(a) for a in ARGS if a.isdigit() and len(a) == 1}
PATHS = [a for a in ARGS if a not in ("--target", "bigquery", "duckdb", "--strict", "--no-memory")
         and not (a.isdigit() and len(a) == 1)]
DB = Path(PATHS[0]).resolve() if PATHS else HERE / "velib_dbt" / "velib.duckdb"
PROJECT = DB.parent if PATHS else HERE / "velib_dbt"
GCP_PROJECT = os.environ.get("GCP_PROJECT", "grooptown-dbt-tp")
DATASET = os.environ.get("DBT_STUDENT_DATASET", "")
CP = json.loads((HERE / "checkpoints.json").read_text(encoding="utf-8"))

try:
    sys.stdout.reconfigure(errors="replace")      # old Windows consoles cannot print ✓ / ✗
except AttributeError:
    pass
COLOR = sys.stdout.isatty() and os.environ.get("NO_COLOR") is None
GREEN, RED, GREY, BOLD, END = (("\033[32m", "\033[31m", "\033[90m", "\033[1m", "\033[0m") if COLOR
                               else ("", "", "", "", ""))
TITLE = {0: "setup", 1: "worked example", 2: "business rules and marts", 3: "open task (one option)",
         4: "production patterns"}


class Fail(Exception):
    """A check that did not pass: the message is the hint shown to the student."""


class FailNow(Fail):
    """A failure that a checkpoint done earlier does not cover (a file the student must put back)."""


# ----------------------------------------------------------------------------------------- what dbt left on disk
class Project:
    def __init__(self, root: Path):
        self.root = root
        self._manifest = None
        self._log = None

    @property
    def manifest(self):
        if self._manifest is None:
            path = self.root / "target" / "manifest.json"
            if not path.exists():
                raise Fail("no target/manifest.json yet: run a dbt command (dbt build) in velib_dbt/ first")
            self._manifest = json.loads(path.read_text(encoding="utf-8"))
        return self._manifest

    def node(self, unique_id):
        return self.manifest["nodes"].get(unique_id)

    def tests_on(self, model):
        """Generic tests attached to a model (enabled ones only: disabled nodes are not in `nodes`)."""
        return [n for n in self.manifest["nodes"].values()
                if n["resource_type"] == "test" and n.get("attached_node") == f"model.velib_dbt.{model}"]

    @property
    def log(self):
        """name -> (status, count) of the LAST time dbt ran it, read from logs/dbt.log (and its rotated copies)."""
        if self._log is None:
            self._log, self.debug_ok = {}, None
            logs = self.root / "logs"
            files = sorted(logs.glob("dbt.log*"), key=lambda p: -int(p.suffix[1:]) if p.suffix[1:].isdigit() else 0)
            pat = re.compile(r"\d+ of \d+ (PASS|WARN|FAIL|ERROR|SKIP)(?: (\d+))? (\S+)")
            for f in files:
                for line in f.read_text(encoding="utf-8", errors="replace").splitlines():
                    m = pat.search(line)
                    if m:
                        self._log[m.group(3)] = (m.group(1), int(m.group(2) or 0))
                    elif "All checks passed!" in line:
                        self.debug_ok = True
                    elif re.search(r"\d+ checks? failed", line):
                        self.debug_ok = False
        return self._log

    def file(self, rel):
        return (self.root / rel).read_text(encoding="utf-8") if (self.root / rel).exists() else None


P = Project(PROJECT)


# ---------------------------------------------------------------------------------------------------- warehouse
class Warehouse:
    def __init__(self):
        self.error = None
        self.tables = set()
        try:
            self.rows, self.T, self.tables = (self._bigquery() if TARGET == "bigquery" else self._duckdb())
        except Fail as e:
            self.error = str(e)

    def _duckdb(self):
        try:
            import duckdb
        except ImportError:
            raise Fail("duckdb is not installed in this Python: activate the venv (source .venv/bin/activate)")
        if not DB.exists():
            raise Fail(f"no warehouse file {DB.name} yet: run `dbt build` in velib_dbt/ (Part 1, step 1.3)")
        try:
            con = duckdb.connect(str(DB), read_only=True)
        except duckdb.IOException:
            raise Fail("velib.duckdb is locked by another program (dbt still running? a DuckDB tool opened it for "
                       "writing?): wait or close it, then run the check again")
        # the staging views read 'data/landing/*.parquet', a path RELATIVE to the dbt project folder
        os.chdir(DB.parent)
        self.con = con
        rows = lambda sql: con.execute(sql).fetchall()
        tables = {r[0] for r in rows("select table_name from information_schema.tables")}
        return rows, (lambda name: name), tables

    def _bigquery(self):
        if not DATASET:
            raise Fail("set your dataset first: export DBT_STUDENT_DATASET=dbt_<your name>  (the one dbt uses)")
        try:
            from google.cloud import bigquery          # installed with dbt-bigquery
        except ImportError:
            raise Fail("pip install dbt-bigquery==1.12.4 (it brings google-cloud-bigquery), venv activated")
        client = bigquery.Client(project=GCP_PROJECT, location="EU")
        cfg = bigquery.QueryJobConfig(maximum_bytes_billed=1_000_000_000)   # same safety net as profiles.yml
        rows = lambda sql: [tuple(r.values()) for r in client.query(sql, job_config=cfg).result()]
        tables = {r[0] for r in rows(
            f"select table_name from `{GCP_PROJECT}.{DATASET}.INFORMATION_SCHEMA.TABLES`")}
        return rows, (lambda name: f"`{GCP_PROJECT}.{DATASET}.{name}`"), tables

    def need(self, *names):
        if self.error:
            raise Fail(self.error)
        for name in names:
            if name not in self.tables:
                raise Fail(f"{name} is not built yet")

    def one(self, sql):
        return self.rows(sql)[0][0]


W = Warehouse()


def run_test(node):
    """-> number of rows the test returns now (0 = pass). DuckDB: runs the compiled SQL; BigQuery: last logged result."""
    name = node["name"]
    if TARGET == "duckdb" and not W.error:
        path = P.root / (node.get("compiled_path") or "")
        if node.get("compiled_path") and path.exists():
            sql = path.read_text(encoding="utf-8")
            try:
                return W.one(f"select count(*) from (\n{sql}\n) as t")
            except Exception as e:                      # noqa: BLE001 - shown to the student as a hint
                raise Fail(f"its compiled SQL fails: {str(e).splitlines()[0][:140]}")
    if name in P.log:
        status, count = P.log[name]
        return 0 if status == "PASS" else max(count, 1)
    raise Fail(f"test {name} has not run yet: dbt test (or dbt build)")


def find_test(pred, tests):
    return [t for t in tests if pred(t)]


def meta(t):
    return (t.get("test_metadata") or {}).get("name"), (t.get("test_metadata") or {}).get("kwargs") or {}


# ------------------------------------------------------------------------------------------------------ answers
def load_answers():
    path = ANSWERS_FILE
    if not path.exists():
        return {}
    try:
        # compiled from the source every run: no __pycache__, so an edit made in the same second
        # with the same file size is never hidden by stale bytecode (#1014)
        with open(path, encoding="utf-8") as fh:
            code = compile(fh.read(), str(path), "exec")
        mod = {"__name__": "my_answers", "__file__": str(path)}
        exec(code, mod)
        return dict(mod.get("ANSWERS", {}))
    except Exception as e:                                # noqa: BLE001
        print(f"{RED}my_answers.py has an error, fix it first: {e}{END}")
        return {}


ANSWERS = load_answers()


def norm_cmd(text):
    t = " ".join(str(text).replace("-s ", "--select ").split()).lower()
    return t.replace("path:models/staging", "staging").replace("models/staging", "staging").rstrip("/")


def answer(qid):
    got, want = ANSWERS.get(qid), CP["answers"][qid]
    if got is None or (isinstance(got, str) and not got.strip()):
        raise Fail("not answered yet: write your answer in my_answers.py")
    if qid == "Q1.4":
        ok = norm_cmd(got) in [norm_cmd(w) for w in want]
    elif isinstance(want, (int, float)) and not isinstance(want, bool):
        text = str(got).strip().replace(" ", "").replace("_", "")
        # whole numbers: "2400", "2,400", "2 400" are all fine; decimals: "0.5" or "0,5"
        text = text.replace(",", "") if isinstance(want, int) else text.replace(",", ".")
        try:
            ok = abs(float(text) - want) < 1e-6
        except ValueError:
            raise Fail("write a whole number, digits only, e.g. 2400 (no quotes needed)")
    else:
        ok = str(got).strip().lower().strip("().") == str(want).lower()
    if not ok:
        raise Fail("not this one: " + CP["answer_hints"][qid])
    return True


# --------------------------------------------------------------------------------------------- Part 0: setup
def c_python():
    v = sys.version_info
    if not (3, 10) <= (v.major, v.minor) <= (3, 14):
        raise Fail(f"Python {v.major}.{v.minor}: dbt-core 1.12 needs 3.10 to 3.14 (LAB.md 0.1)")
    if sys.prefix == sys.base_prefix:
        raise Fail("no virtual environment active: source .venv/bin/activate (Windows: .venv\\Scripts\\Activate.ps1)")
    return True


def c_packages():
    import importlib.metadata as md
    missing = []
    for line in (HERE / "requirements.txt").read_text(encoding="utf-8").splitlines():
        line = line.split("#", 1)[0].strip()
        if "==" in line:
            name = line.split("==")[0].strip()
            try:
                md.version(name)
            except md.PackageNotFoundError:
                missing.append(name)
    if missing:
        raise Fail(f"not installed in this venv: {', '.join(missing)}: python -m pip install -r requirements.txt")
    dbt = shutil.which("dbt")
    venv_dbt = Path(sys.prefix) / ("Scripts" if os.name == "nt" else "bin") / ("dbt.exe" if os.name == "nt" else "dbt")
    if not dbt:
        raise Fail("no `dbt` command on the PATH: activate the venv in this terminal")
    if Path(dbt).resolve() != venv_dbt.resolve():
        raise Fail(f"the `dbt` your shell runs is {dbt}, not the venv's one: activate the venv in THIS terminal, "
                   "then `hash -r` (zsh: `rehash`); `which dbt` must end with .venv/bin/dbt (LAB.md 0.2)")
    return True


def c_profile():
    text = P.file("profiles.yml")
    if text is None:
        raise Fail("velib_dbt/profiles.yml does not exist: cp profiles.yml.example profiles.yml (step 0.4)")
    return True


def c_debug():
    P.log
    if P.debug_ok is None:
        raise Fail("run `dbt debug` in velib_dbt/ (its last line must be: All checks passed!)")
    if not P.debug_ok:
        raise Fail("your last `dbt debug` failed: read its output (profile? wrong dbt on PATH?)")
    return True


def c_deps():
    if not (P.root / "dbt_packages" / "dbt_utils" / "dbt_project.yml").exists():
        raise Fail("dbt_utils is not installed: dbt deps (offline: python -m zipfile -e ../dbt_packages-offline.zip .)")
    return True


# ---------------------------------------------------------------------------------- Part 1: worked example
def c_seed():
    if not W.error and "day_periods" not in W.tables:
        raise Fail("day_periods is not built yet: run `dbt seed` first (it creates the table from seeds/day_periods.csv), "
                   "then the models that ref() it (or `dbt build`, which runs seeds first)")
    W.need("day_periods")
    got = W.one(f"select count(*) from {W.T('day_periods')}")
    if got != 24:
        raise Fail(f"day_periods has {got} rows, expected 24: dbt seed --full-refresh")
    if TARGET == "bigquery":
        typ = W.one(f"select data_type from `{GCP_PROJECT}.{DATASET}.INFORMATION_SCHEMA.COLUMNS` "
                    "where table_name = 'day_periods' and column_name = 'hour'")
    else:
        typ = W.one("select data_type from information_schema.columns "
                    "where table_name = 'day_periods' and column_name = 'hour'")
    if str(typ).upper() not in ("INTEGER", "INT64", "BIGINT", "INT"):
        raise Fail(f"day_periods.hour is {typ}, not a whole number: this table was not made by `dbt seed` with "
                   "seeds/_seeds.yml (column_types). Run `dbt seed --full-refresh`, then `dbt build`")
    return True


def c_source_warn():
    name = next((n for n in P.log if n.startswith("dbt_utils_source_unique_combination_of_columns_velib_landing_station_s")), None)
    if not name:
        raise Fail("the source tests have not run yet: dbt build --select staging")
    status, count = P.log[name]
    if (status, count) != ("WARN", CP["1.landing_duplicates"]):
        raise Fail(f"the uniqueness test on the source says {status} {count}, expected WARN 2400")
    return True


def c_stg_rows():
    W.need("stg_station_status")
    got = W.one(f"select count(*) from {W.T('stg_station_status')}")
    if got != CP["1.stg_station_status_rows"]:
        raise Fail(f"{got} rows, expected {CP['1.stg_station_status_rows']} (114,000 landing rows - 2,400 duplicates)")
    first = str(W.one(f"select min(polled_at) from {W.T('stg_station_status')}"))
    if first != CP["1.first_poll_paris_time"]:
        raise Fail(f"first poll = {first}, expected {CP['1.first_poll_paris_time']} (Paris time, macro epoch_to_paris_time)")
    return True


def c_stg_info():
    W.need("stg_station_information")
    got = W.one(f"select count(*) from {W.T('stg_station_information')}")
    if got != CP["1.stg_station_information_rows"]:
        raise Fail(f"{got} rows, expected {CP['1.stg_station_information_rows']}")
    return True


def c_full_build():
    W.need("dim_stations")
    got = W.one(f"select count(*) from {W.T('dim_stations')}")
    if got != CP["1.stg_station_information_rows"]:
        raise Fail(f"dim_stations has {got} rows, expected 198: dbt build")
    return True


def c_compile():
    text = P.file("target/compiled/velib_dbt/models/staging/stg_station_status.sql")
    if text is None:
        raise Fail("not compiled yet: dbt compile --select stg_station_status")
    if "{{" in text or ("Europe/Paris" not in text and "europe/paris" not in text.lower()):
        raise Fail("the compiled file still has Jinja: run dbt compile --select stg_station_status again")
    return True


def c_docs():
    if not (P.root / "target" / "catalog.json").exists() or not (P.root / "target" / "index.html").exists():
        raise Fail("no documentation yet: dbt docs generate")
    return True


# -------------------------------------------------------------------------------------------- Part 2: marts
def c_int():
    W.need("int_station_status_checked")
    n = W.one(f"select count(*) from {W.T('int_station_status_checked')}")
    if n != CP["2.1.int_station_status_checked_rows"]:
        raise Fail(f"{n} rows, expected 111600 (no row lost): fewer rows = an INNER join dropped the unknown "
                   "stations, use a LEFT join")
    got = dict(W.rows(f"select reject_reason, count(*) from {W.T('int_station_status_checked')} "
                      "where reject_reason is not null group by 1 order by 1"))
    if got != CP["2.1.reject_reasons"]:
        raise Fail(f"reject reasons {got}, expected {CP['2.1.reject_reasons']}: rules in order, unknown station "
                   "first, then bikes OR docks < 0, then bikes > capacity")
    return True


def c_fct():
    W.need("fct_station_status")
    n = W.one(f"select count(*) from {W.T('fct_station_status')}")
    if n != CP["2.2.fct_station_status_rows"]:
        raise Fail(f"{n} rows, expected 110452: keep the rows WHERE reject_reason IS NULL (not `= null`); after the "
                   "2.3 sabotage, put your `where` back and rebuild")
    got = {str(d): {"polls": p, "rows": r} for d, p, r in W.rows(
        f"select poll_date, count(distinct polled_at), count(*) from {W.T('fct_station_status')} group by 1 order by 1")}
    if got != CP["2.2.fct_per_date"]:
        raise Fail(f"per day {got}, expected {CP['2.2.fct_per_date']}")
    return True


def c_rejected():
    W.need("rejected_station_status")
    n = W.one(f"select count(*) from {W.T('rejected_station_status')}")
    if n != CP["2.2.rejected_station_status_rows"]:
        raise Fail(f"{n} rows, expected 1148: keep the rows WHERE reject_reason IS NOT NULL")
    return True


def singular(name):
    node = P.node(f"test.velib_dbt.{name}")
    if node is None:
        raise Fail(f"tests/{name}.sql is still disabled (delete its first line) or dbt has not parsed it yet "
                   "(dbt test --select test_type:singular)")
    return node


def c_reconciliation():
    text = P.file("tests/assert_no_row_lost.sql") or ""
    if "____" in text:
        raise Fail("tests/assert_no_row_lost.sql still has a blank ____")
    node = singular("assert_no_row_lost")
    bad = run_test(node)
    if bad:
        raise Fail(f"the test returns {bad} row(s) on your warehouse: staged must equal valid + rejected")
    compiled = P.root / (node.get("compiled_path") or "-")
    if TARGET == "duckdb" and compiled.is_file():   # does it catch a lost or extra row? run it on a sabotaged fact
        sql = compiled.read_text(encoding="utf-8")
        broken = re.sub(r'(?:"[^"]+"\.)*"fct_station_status"', '(select * from "int_station_status_checked")', sql)
        if broken == sql or W.one(f"select count(*) from (\n{broken}\n) as t") == 0:
            raise Fail("your test passes, but it also passes when fct keeps every row (`where true`): it must "
                       "return a row when staged <> valid + rejected")
    return True


def c_two_singular():
    for name in ("assert_bike_types_add_up", "assert_bikes_plus_docks_within_capacity"):
        bad = run_test(singular(name))
        if bad:
            raise Fail(f"{name} returns {bad} row(s): is fct_station_status built with the right `where`?")
    return True


REQUIRED_FCT_TESTS = [
    ("unique_combination_of_columns on [station_id, polled_at_epoch]",
     lambda t: meta(t)[0] == "unique_combination_of_columns"
     and set(meta(t)[1].get("combination_of_columns") or []) == {"station_id", "polled_at_epoch"}),
    ("not_null on station_id", lambda t: meta(t)[0] == "not_null" and t.get("column_name") == "station_id"),
    ("relationships station_id -> dim_stations", lambda t: meta(t)[0] == "relationships"
     and t.get("column_name") == "station_id" and "dim_stations" in str(meta(t)[1].get("to"))),
    ("not_null on polled_at", lambda t: meta(t)[0] == "not_null" and t.get("column_name") == "polled_at"),
    ("accepted_range min 0 on bikes", lambda t: meta(t)[0] == "accepted_range" and t.get("column_name") == "bikes"
     and meta(t)[1].get("min_value") == 0),
    ("accepted_range min 0 on docks", lambda t: meta(t)[0] == "accepted_range" and t.get("column_name") == "docks"
     and meta(t)[1].get("min_value") == 0),
]


def c_yaml_declared():
    tests = P.tests_on("fct_station_status")
    missing = [label for label, pred in REQUIRED_FCT_TESTS if not find_test(pred, tests)]
    if missing:
        raise Fail(f"missing in _marts__models.yml under fct_station_status: {'; '.join(missing)} "
                   "(then dbt test --select fct_station_status)")
    node = P.node("model.velib_dbt.fct_station_status")
    if node and not (node.get("description") or "").strip():
        raise Fail("give fct_station_status a description: line in the YAML")
    return True


def c_yaml_pass():
    tests = P.tests_on("fct_station_status")
    if not tests:
        raise Fail("no test on fct_station_status yet (step 2.3 c)")
    failing = [f"{t['name']} ({n} rows)" for t in tests for n in [run_test(t)] if n]
    if failing:
        raise Fail("failing: " + ", ".join(failing))
    return True


def c_hourly():
    W.need("mart_station_hourly")
    n = W.one(f"select count(*) from {W.T('mart_station_hourly')}")
    polls = W.one(f"select sum(polls) from {W.T('mart_station_hourly')}")
    if (n, polls) != (CP["2.4.mart_station_hourly_rows"], CP["2.4.mart_station_hourly_polls"]):
        raise Fail(f"{n} rows / {polls} polls, expected 9384 / 109083: delete the first line, dbt build "
                   "--select mart_station_hourly")
    return True


def c_rhythm():
    W.need("mart_network_rhythm")
    n = W.one(f"select count(*) from {W.T('mart_network_rhythm')}")
    if n != 24:
        raise Fail(f"{n} rows, expected 24: one row per hour, group by poll_hour")
    if W.one(f"select count(*) from {W.T('mart_network_rhythm')} where period is null"):
        raise Fail("some hours have no period: join the seed day_periods (dbt seed, or dbt build)")
    shares = W.rows(f"select empty_share, full_share from {W.T('mart_network_rhythm')} order by poll_hour")
    close = lambda a, b: all(x is not None and abs(x - y) < 1e-4 for x, y in zip(a, b))
    if not close([r[0] for r in shares], CP["2.5.empty_share_by_hour"]):
        raise Fail("empty shares differ from Day 1: empty_share = round(avg(is_empty), 4)")
    if not close([r[1] for r in shares], CP["2.5.full_share_by_hour"]):
        raise Fail("full shares differ from Day 1: a station is full when docks = 0")
    return True


def c_analysis():
    text = P.file("target/compiled/velib_dbt/analyses/top_empty_stations.sql")
    if text is None:
        raise Fail("delete the first line of analyses/top_empty_stations.sql, then dbt show --select top_empty_stations")
    if TARGET != "duckdb":
        return True
    if W.error:
        raise Fail(W.error)
    top = W.rows(f"select * from (\n{text}\n) as t limit 1")
    if not top or not str(top[0][1]).startswith("Victor Cousin") or abs(float(top[0][3]) - 0.229) > 0.001:
        raise Fail(f"top station {top[0][1:] if top else None}, expected Victor Cousin - C... with about 0.229")
    return True


# ---------------------------------------------------------------------------------------- Part 3: open task
def c_3a_table():
    W.need("mart_station_empty_events")
    got = dict(W.rows(f"select event, count(*) from {W.T('mart_station_empty_events')} group by 1 order by 1"))
    if got != CP["3A.empty_events"]:
        raise Fail(f"{got}, expected {CP['3A.empty_events']}: lag(bikes) over (partition by station_id order by "
                   "polled_at_epoch), renting stations only")
    return True


def c_3a_yaml():
    node = P.node("model.velib_dbt.mart_station_empty_events")
    if node is None:
        raise Fail("mart_station_empty_events is not enabled yet: fill the blanks of models/marts/mart_station_empty_events.sql, "
                   "delete its first line {{ config(enabled = false) }}, then dbt build --select mart_station_empty_events")
    if not (node.get("description") or "").strip():
        raise Fail("add the model to _marts__models.yml with a description:")
    av = [t for t in P.tests_on("mart_station_empty_events") if meta(t)[0] == "accepted_values"
          and t.get("column_name") == "event"
          and set(meta(t)[1].get("values") or []) == {"became_empty", "no_longer_empty"}]
    if not av:
        raise Fail("add an accepted_values test on `event` (values became_empty, no_longer_empty)")
    if run_test(av[0]):
        raise Fail("the accepted_values test on event fails: dbt test --select mart_station_empty_events")
    return True


def c_3b_test():
    node = P.node("test.velib_dbt.warn_feed_gaps")
    if node is None:
        raise Fail("warn_feed_gaps is not enabled yet: fill the blanks of tests/warn_feed_gaps.sql, delete its first line "
                   "{{ config(enabled = false) }}, then dbt test --select warn_feed_gaps")
    if str(node["config"].get("severity", "")).lower() != "warn":
        raise Fail("start the file with {{ config(severity = 'warn') }}: holes are real, the test must WARN")
    return True


def c_3b_rows():
    node = P.node("test.velib_dbt.warn_feed_gaps")
    if node is None:
        raise Fail("warn_feed_gaps is not enabled yet (first line of tests/warn_feed_gaps.sql)")
    n = run_test(node)
    if n != 3:
        raise Fail(f"your test returns {n} row(s), expected 3 (WARN 3): one row per poll that comes more than "
                   "7.5 minutes after the previous one")
    if TARGET == "duckdb" and (P.root / (node.get("compiled_path") or "-")).is_file():
        sql = (P.root / node["compiled_path"]).read_text(encoding="utf-8")
        rows = W.rows(f"select * from (\n{sql}\n) as t")
        nums = sorted(round(float(v), 1) for r in rows for v in r
                      if isinstance(v, (int, float)) and not isinstance(v, bool) and 5 < float(v) < 200)
        want = sorted(CP["3B.feed_gaps_minutes"])
        if len(nums) != 3 or any(abs(a - b) > 0.15 for a, b in zip(nums, want)):
            raise Fail(f"gaps in minutes found: {nums}; add the gap in minutes as a column, e.g. "
                       "round((polled_at_epoch - prev_epoch) / 60.0, 1)")
    return True


def unit_tests():
    return [u for u in P.manifest.get("unit_tests", {}).values() if u.get("model") == "int_station_status_checked"]


def c_3c_declared():
    units = unit_tests()
    if not units:
        raise Fail("no unit_tests: block for int_station_status_checked yet: uncomment the skeleton at the end of "
                   "models/intermediate/_intermediate__models.yml and fill its blanks")
    u = units[0]
    given = {g["input"]: g.get("rows") or [] for g in u.get("given", [])}
    stg = next((rows for k, rows in given.items() if "stg_station_status" in k), [])
    info = next((rows for k, rows in given.items() if "stg_station_information" in k), [])
    expect = (u.get("expect") or {}).get("rows") or []
    if len(stg) < 4 or not info:
        raise Fail("give at least 4 rows of stg_station_status and 1 station of stg_station_information")
    reasons = {r.get("reject_reason") for r in expect}
    if not {"negative_value", "over_capacity", "unknown_station", None} <= reasons:
        raise Fail(f"expected reasons {sorted(map(str, reasons))}: one row per reason plus one valid row (null)")
    known = {r.get("station_id") for r in info}
    trap = [r for r in stg if r.get("station_id") not in known and min(r.get("bikes", 0), r.get("docks", 0)) < 0]
    if not trap:
        raise Fail("add the trap: an UNKNOWN station with a negative counter (which reason wins?)")
    return True


def c_3c_pass():
    units = unit_tests()
    if not units:
        raise Fail("no unit test yet")
    name = units[0]["name"]
    key = f"int_station_status_checked::{name}"
    rr = P.root / "target" / "run_results.json"
    status = None
    if rr.exists():
        for r in json.loads(rr.read_text(encoding="utf-8")).get("results", []):
            if r["unique_id"] == units[0]["unique_id"]:
                status = r["status"]
    if status is None and key in P.log:
        status = P.log[key][0].lower()
    if status is None:
        raise Fail("run it: dbt test --select test_type:unit")
    if status != "pass":
        raise Fail(f"your unit test says {status}: read the diff dbt prints (which reason wins for an unknown "
                   "station with a negative counter?)")
    return True


def c_exposure():
    exps = [e for e in P.manifest.get("exposures", {}).values()
            if "model.velib_dbt.mart_network_rhythm" in (e.get("depends_on") or {}).get("nodes", [])]
    if not exps:
        raise Fail("declare an exposure that depends_on ref('mart_network_rhythm') (★ Going further)")
    return True


# ------------------------------------------------------------------------------------------ Part 4: live feed
P4 = {1: {"live_polls": 57400, "live_polls_naive": 57400, "snap_rows": 198, "snap_current": 198},
      2: {"live_polls": 80400, "live_polls_naive": 80400, "snap_rows": 200, "snap_current": 198},
      3: {"live_polls": 111600, "live_polls_naive": 109200, "snap_rows": 201, "snap_current": 197}}


def batch():
    W.need("stg_live_station_status")
    return W.one(f"select max(batch_id) from {W.T('stg_live_station_status')}") or 0


def c_4_on():
    text = P.file("dbt_project.yml") or ""
    if not re.search(r"^\s*part4_live:\s*true", text, re.M):
        raise Fail("set part4_live: true at the end of dbt_project.yml")
    W.need("live_polls")
    return True


def c_4_counts():
    W.need("live_polls", "live_polls_naive")
    b = batch()
    got = {"live_polls": W.one(f"select count(*) from {W.T('live_polls')}"),
           "live_polls_naive": W.one(f"select count(*) from {W.T('live_polls_naive')}")}
    want = {k: P4[b][k] for k in got}
    if got != want:
        lp, nv = got["live_polls"], got["live_polls_naive"]
        if b == 3 and nv == lp == P4[3]["live_polls"]:
            why = ("live_polls_naive has every row, so it never skipped the late 08:00 polls: it was built only ONCE "
                   "after the 3 batches (its first run reads everything), or rebuilt with --full-refresh. The naive "
                   "model must be built after EACH batch to show its bug.")
        elif lp > P4[b]["live_polls"]:
            why = ("live_polls has too many rows: duplicates, i.e. live_polls.sql still without unique_key/merge "
                   "(experiment 4.1 b), or batches replayed on top of old tables. Put live_polls.sql back first.")
        else:
            why = "a batch was delivered but not built (or built twice with --full-refresh)."
        raise Fail(f"after batch {b}: live_polls {lp}, naive {nv}, expected {want['live_polls']} and "
                   f"{want['live_polls_naive']}. What went wrong: {why} Start Part 4 again, from velib_dbt/: "
                   "(1) python ../live_feed.py reset --all   (2) then 3 times: python ../live_feed.py next && "
                   "dbt build --select live+ snap_stations")
    if b < 3:
        raise Fail(f"right so far (batch {b} of 3): deliver and build the next batch (python ../live_feed.py next)")
    return True


def c_4_warn():
    text = P.file("models/live/live_polls.sql") or ""     # checked first: the 4.1 b file must be back, even
    if "unique_key" not in text or "merge" not in text:    # when the WARN was right earlier (FailNow, never covered)
        raise FailNow("models/live/live_polls.sql is not back to merge + unique_key: put the file back (4.1 b)")
    status = P.log.get("warn_live_polls_naive_incomplete")
    if batch() < 3:
        raise Fail("comes after batch 3")
    if not status or status[0] != "WARN":
        raise Fail(f"warn_live_polls_naive_incomplete says {status}, expected WARN 1 after batch 3: the naive model "
                   "was not built after each batch (see the 4.1 line above for the commands)")
    return True


def c_4_snapshot():
    W.need("snap_stations")
    b = batch()
    got = (W.one(f"select count(*) from {W.T('snap_stations')}"),
           W.one(f"select count(*) from {W.T('snap_stations')} where dbt_valid_to is null"))
    want = (P4[b]["snap_rows"], P4[b]["snap_current"])
    if got != want:
        raise Fail(f"{got[0]} rows / {got[1]} current, expected {want[0]} / {want[1]}: run the snapshot after EACH "
                   "batch (a skipped batch = a lost version). Start Part 4 again: python ../live_feed.py reset --all, "
                   "then 3 times: python ../live_feed.py next && dbt build --select live+ snap_stations")
    if b < 3:
        raise Fail(f"right so far (batch {b} of 3): deliver and build the next batch")
    hist = [r[0] for r in W.rows(f"select capacity from {W.T('snap_stations')} where station_id = 6296 "
                                 "order by dbt_valid_from")]
    if hist != [34, 38, 36]:
        raise Fail(f"station 6296 capacity history {hist}, expected [34, 38, 36]")
    return True


def c_4_freshness():
    if not (P.root / "target" / "sources.json").exists():
        raise Fail("run dbt source freshness (step 4.3)")
    return True


def c_4_contract():
    node = P.node("model.velib_dbt.dim_stations")
    if node is None:
        raise Fail("dim_stations is not in the project")
    if not (node["config"].get("contract") or {}).get("enforced"):
        raise Fail("add config: contract: enforced: true under dim_stations in _marts__models.yml")
    want = {"station_id": "bigint", "station_code": "varchar", "station_name": "varchar", "lat": "double",
            "lon": "double", "capacity": "integer"}
    got = {c: (v.get("data_type") or "").lower() for c, v in node["columns"].items()}
    if TARGET == "bigquery":            # same types, BigQuery names
        names = {"string": "varchar", "float64": "double", "int64": "bigint"}
        got = {c: names.get(t, t) for c, t in got.items()}
        want = {**want, "capacity": "bigint"} if got.get("capacity") == "bigint" else want
    wrong = [f"{c}: {t}" for c, t in want.items() if got.get(c) != t]
    if wrong:
        raise Fail("data_type missing or different: " + ", ".join(wrong))
    nn = [c for c in node["columns"]["station_id"].get("constraints", []) if c.get("type") == "not_null"]
    if not nn:
        raise Fail("add constraints: [{type: not_null}] on station_id")
    if TARGET == "duckdb":
        W.need("dim_stations")
        typ = W.one("select data_type from information_schema.columns where table_name = 'dim_stations' "
                    "and column_name = 'capacity'")
        if typ != "INTEGER":
            raise Fail(f"dim_stations.capacity is {typ} in the warehouse: put the SQL back, dbt build --select dim_stations")
    return True


# ------------------------------------------------------------------------------------------------ the checks
# (part, id, label, function, optional)
A = lambda q: (lambda: answer(q))
CHECKS = [
    (0, "0.1", "Python 3.10-3.14 in a virtual environment", c_python, False),
    (0, "0.2", "pinned packages, and `dbt` = the venv's one", c_packages, False),
    (0, "0.4", "profiles.yml copied", c_profile, False),
    (0, "0.5", "dbt debug: All checks passed!", c_debug, False),
    (0, "0.5", "dbt_utils installed (dbt deps or the offline zip)", c_deps, False),
    (1, "Q1.1", "why views for staging, tables for marts", A("Q1.1"), False),
    (1, "1.3", "seed day_periods loaded (24 rows)", c_seed, False),
    (1, "1.3", "source uniqueness test: WARN 2400", c_source_warn, False),
    (1, "Q1.2", "rows flagged by the uniqueness test", A("Q1.2"), False),
    (1, "1.3", "stg_station_status: 111600 rows, first poll in Paris time", c_stg_rows, False),
    (1, "1.3", "stg_station_information: 198 rows", c_stg_info, False),
    (1, "1.3", "dbt build: dim_stations built", c_full_build, False),
    (1, "1.4", "compiled SQL of stg_station_status", c_compile, False),
    (1, "Q1.4", "the command that only runs the staging tests", A("Q1.4"), False),
    (1, "1.5", "documentation generated", c_docs, False),
    (1, "Q1.6a", "seen in DuckDB: smallest `bikes` of stg_station_status", A("Q1.6a"), False),
    (1, "Q1.6b", "seen in DuckDB: largest capacity of dim_stations", A("Q1.6b"), False),
    (2, "2.1", "int_station_status_checked: no row lost, 3 reject reasons", c_int, False),
    (2, "2.2", "fct_station_status: 110452 rows, polls per day", c_fct, False),
    (2, "2.2", "rejected_station_status: 1148 rows", c_rejected, False),
    (2, "2.3a", "reconciliation test passes and catches a lost row", c_reconciliation, False),
    (2, "2.3b", "the two other singular tests enabled and passing", c_two_singular, False),
    (2, "2.3c", "the 6 YAML tests of fct_station_status declared", c_yaml_declared, False),
    (2, "2.3c", "the YAML tests of fct_station_status pass", c_yaml_pass, False),
    (2, "Q2.3a", "sabotage: rows reported by the relationships test", A("Q2.3a"), False),
    (2, "Q2.3b", "a test vs a wrong number in a meeting", A("Q2.3b"), False),
    (2, "2.4", "mart_station_hourly: 9384 rows, 109083 polls", c_hourly, False),
    (2, "2.5", "mart_network_rhythm: 24 hours, periods, the 48 Day 1 shares", c_rhythm, False),
    (2, "2.5", "analysis top_empty_stations: Victor Cousin, about 0.229", c_analysis, False),
    (2, "Q2.5a", "hour when the network is most often empty", A("Q2.5a"), False),
    (2, "Q2.5b", "why then: commuters' trips", A("Q2.5b"), False),
    (3, "3A", "mart_station_empty_events: 784 / 770 events", c_3a_table, "A"),
    (3, "3A", "description + accepted_values test on event, passing", c_3a_yaml, "A"),
    (3, "3B", "warn_feed_gaps exists with severity warn", c_3b_test, "B"),
    (3, "3B", "WARN 3: the three holes, gap in minutes", c_3b_rows, "B"),
    (3, "Q3B", "where the 3 holes come from", A("Q3B"), "B"),
    (3, "3C", "unit test: 4 rows, every reason, the unknown + negative trap", c_3c_declared, "C"),
    (3, "3C", "unit test passes (dbt test --select test_type:unit)", c_3c_pass, "C"),
    (3, "★", "exposure on mart_network_rhythm", c_exposure, "★"),
    (4, "4.0", "part4_live: true, batch delivered, live models built", c_4_on, False),
    (4, "4.1", "after batch 3: live_polls 111600, naive 109200", c_4_counts, False),
    (4, "4.1", "naive model WARN 1, live_polls.sql put back", c_4_warn, False),
    (4, "Q4.1a", "the 2,400 polls the naive model missed", A("Q4.1a"), False),
    (4, "Q4.1b", "duplicated rows after batch 2 without unique_key", A("Q4.1b"), False),
    (4, "Q4.1c", "why not always --full-refresh", A("Q4.1c"), False),
    (4, "4.2", "snapshot: 201 rows, 197 current, 6296 = 34 -> 38 -> 36", c_4_snapshot, False),
    (4, "Q4.2", "a snapshot that did not run", A("Q4.2"), False),
    (4, "4.3", "dbt source freshness has run", c_4_freshness, False),
    (4, "Q4.3a", "what freshness said for a 30-hour-old load", A("Q4.3a"), False),
    (4, "Q4.3b", "why load time, and where to run it", A("Q4.3b"), False),
    (4, "4.4", "contract on dim_stations: enforced, 6 types, not_null", c_4_contract, False),
    (4, "Q4.4a", "what dbt said when the contract was broken", A("Q4.4a"), False),
    (4, "Q4.4b", "contract vs test", A("Q4.4b"), False),
]


def bar(done, total, width=20):
    full = width * done // total if total else 0          # fills with right checks only, full only when all right
    return "█" * full + "░" * (width - full)


def verdict_line(label, right, total, next_step):
    """Second progress line (lab rule, Thibaut 2026-12-12): % of RIGHT checks only (✗ = wrong or not done yet,
    never right); ✓ done only when every check is right."""
    pct = 100 * right // total if total else 100          # floor: 99.9% never prints as 100%
    if right >= total:
        return f"{label}: {pct}% right · ✓ done, {next_step}"
    left = total - right
    return (f"{label}: {pct}% right · ✗ not done yet: fix the {left} ✗ check{'s' if left > 1 else ''} above "
            f"(what to do is printed next to {'it' if left == 1 else 'each'})")


# Part 4 checkpoints that read the live tables: the later experiments (4.1 b without unique_key, 4.3 batch loaded
# "30 hours ago", reset --all) rebuild those tables, so a checkpoint done right before would turn ✗ again. A checker
# must not punish a later step (Thibaut 2026-12-13, #1090): such a checkpoint is remembered when it first passes.
REMEMBER = {c_4_counts, c_4_warn, c_4_snapshot}
MEMORY_FILE = PROJECT / ".check_progress.json"


def load_memory():
    if NO_MEMORY:
        return {}
    try:
        data = json.loads(MEMORY_FILE.read_text(encoding="utf-8"))
        return data.get(TARGET, {}) if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def save_memory(memory):
    """Best effort: a read-only folder only means no memory, never a crash."""
    if NO_MEMORY:
        return
    try:
        data = json.loads(MEMORY_FILE.read_text(encoding="utf-8")) if MEMORY_FILE.exists() else {}
        if not isinstance(data, dict):
            data = {}
    except (OSError, ValueError):
        data = {}
    data[TARGET] = memory
    try:
        MEMORY_FILE.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    except OSError:
        pass


def run_one(fn):
    """(ok, hint, final): final = a failure that no checkpoint done earlier may cover."""
    try:
        fn()
        return True, "", False
    except FailNow as e:
        return False, str(e), True
    except Fail as e:
        return False, str(e), False
    except Exception as e:                                # noqa: BLE001 - never crash in the middle
        return False, f"could not check ({type(e).__name__}: {str(e).splitlines()[0][:120]})", False


def main():
    print(f"{BOLD}dbt lab: your progress{END}   target {TARGET}: "
          + (f"{GCP_PROJECT}.{DATASET}" if TARGET == "bigquery" else str(DB)))
    if not ANSWERS_FILE.exists():
        print(f"{RED}my_answers.py is missing: get it again from the lab kit{END}")
    score = {}
    memory, memory_changed = load_memory(), False
    for part in range(5):
        if PARTS and part not in PARTS:
            continue
        print(f"\n{BOLD}Part {part}: {TITLE[part]}{END}")
        options = {}
        for p, qid, label, fn, opt in CHECKS:
            if p != part:
                continue
            ok, hint, final = run_one(fn)
            key = f"{qid} {label}"
            if fn in REMEMBER and ok and key not in memory:
                from datetime import datetime
                memory[key] = {"first_right": datetime.now().strftime("%Y-%m-%d %H:%M")}
                memory_changed = True
            if fn in REMEMBER and not ok and not final and key in memory:
                ok = True                                  # right earlier: a later experiment changed the tables
                hint = (f"done earlier ({memory[key]['first_right']}), kept ✓: a later experiment (4.1 b, 4.3, "
                        "reset --all) changed the live tables, nothing to do here (--no-memory = current state only)")
            mark = f"{GREEN}✓{END}" if ok else f"{RED}✗{END}"
            tag = f" [option {opt}]" if opt in ("A", "B", "C") else (" (optional)" if opt == "★" else "")
            print(f"  {mark} {qid:<6} {label}{GREY}{tag}{END}" + (f"\n           {GREY}{hint}{END}" if ok and hint
                                                                  else "" if ok else f"\n           {GREY}hint: {hint}{END}"))
            options.setdefault(opt, []).append(ok)
        if part == 3:
            best = max(("A", "B", "C"), key=lambda o: (sum(options[o]) / len(options[o]), -ord(o)))
            done, total = sum(options[best]), len(options[best])
            print(f"  {GREY}(one option is enough: your best is option {best}){END}")
        else:
            done, total = sum(options.get(False, [])), len(options.get(False, []))
        score[part] = (done, total)
        print(f"  Part {part}: {done} / {total} checks right · {total - done} ✗ (wrong or not done yet)  {bar(done, total)}")
        nxt = f"go to Part {part + 1}" if part < 4 else "the lab is finished"
        line = verdict_line(f"Part {part}", done, total, nxt)
        print("  " + (f"{GREEN}{line}{END}" if done == total else line))
    if memory_changed:
        save_memory(memory)
    core = [score[p] for p in range(4) if p in score]
    if core:
        done, total = sum(d for d, _ in core), sum(t for _, t in core)
        label = f"Overall, Parts {', '.join(str(p) for p in range(4) if p in score)}"
        print(f"\n{BOLD}{label}: {done} / {total} checks right · {total - done} ✗  {bar(done, total)}{END}")
        print(BOLD + verdict_line(label, done, total, "Part 4 is the next step (ISEP, or when you have time)") + END)
    if 4 in score:
        d, t = score[4]
        print(f"Part 4 (production patterns: ISEP, or when you finished Part 3): {d} / {t} checks right · {t - d} ✗")
    print(f"{GREY}Explained answers: ANSWERS.md (open one only after you tried). Telecom: Parts 0-2 in class.{END}")
    return 1 if STRICT and any(d < t for d, t in score.values()) else 0


if __name__ == "__main__":
    sys.exit(main())
