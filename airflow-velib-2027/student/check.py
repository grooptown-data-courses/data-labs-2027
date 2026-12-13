#!/usr/bin/env python3
"""Checker of the Airflow Vélib' lab: tells you, step by step, if your DAGs, runs and answers are right.

    python3 check.py          # every episode
    python3 check.py 3        # Episode 3 only
    python3 check.py 3 -v     # also print what was read (run ids, XCom values)

Read-only: it asks the Airflow REST API (http://localhost:8080/api/v2, user airflow / airflow) and looks at the
files of ./datalake. It never triggers, clears or changes anything. Standard library only (Python 3.9+).
Run it from this folder (the one with compose.yaml). AIRFLOW_PORT in .env or AIRFLOW_URL changes the address.
"""
import json
import os
import re
import runpy
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

if sys.version_info < (3, 9):
    sys.exit(f"Python 3.9 or newer is needed for check.py (you have {sys.version.split()[0]}).")

HERE = Path(__file__).resolve().parent
LAKE = HERE / "datalake"
CONTAINER_LAKE = "/home/airflow/datalake"
VERBOSE = "-v" in sys.argv
GREEN, RED, GREY, BOLD, END = ("\033[32m", "\033[31m", "\033[90m", "\033[1m", "\033[0m") if sys.stdout.isatty() \
    else ("", "", "", "", "")

# expected values computed on the replay dataset (velib-lab-data.zip, 16-17/11/2026); see ANSWERS.md
DAY1, DAY2 = "20261116", "20261117"
EXPECTED = {
    DAY1: {"raw_files": 293, "files": 292, "rows": 58400, "rejected": ["station_status_083500.json"],
           "top": (653140345, 29.6), "hours": 24, "peak_hour": 9, "peak_empty": 13.5},
    DAY2: {"raw_files": 279, "files": 278, "rows": 55600, "rejected": ["station_status_053500.json"],
           "top": (20636368032, 39.5), "hours": 24},
}


def env_file():
    values = {}
    f = HERE / ".env"
    if f.exists():
        for line in f.read_text(encoding="utf-8", errors="replace").splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                k, v = line.split("=", 1)
                values[k.strip()] = v.strip().strip('"').strip("'")
    return values


ENV = env_file()
BASE = os.environ.get("AIRFLOW_URL") or f"http://localhost:{ENV.get('AIRFLOW_PORT', '8080')}"
USER = os.environ.get("AIRFLOW_USER", "airflow")
PASSWORD = os.environ.get("AIRFLOW_PASSWORD", "airflow")


class NotRunning(Exception):
    pass


class Api:
    def __init__(self):
        self.token = None

    def _call(self, method, path, body=None, auth=True):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(BASE + path, data=data, method=method)
        req.add_header("Content-Type", "application/json")
        req.add_header("Accept", "application/json")
        if auth:
            req.add_header("Authorization", "Bearer " + self.login())
        try:
            with urllib.request.urlopen(req, timeout=45) as r:
                return json.loads(r.read() or b"null")
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
            raise
        except (urllib.error.URLError, ConnectionError, TimeoutError) as e:
            raise NotRunning(str(e))

    def login(self):
        if self.token is None:
            got = self._call("POST", "/auth/token", {"username": USER, "password": PASSWORD}, auth=False)
            self.token = got["access_token"]
        return self.token

    def get(self, path, **params):
        q = ("?" + urllib.parse.urlencode(params)) if params else ""
        return self._call("GET", path + q)

    # --- helpers ---
    def dag(self, dag_id):
        return self.get(f"/api/v2/dags/{dag_id}/details")

    def tasks(self, dag_id):
        got = self.get(f"/api/v2/dags/{dag_id}/tasks")
        return {t["task_id"]: t for t in (got or {}).get("tasks", [])}

    def runs(self, dag_id, limit=100):
        got = self.get(f"/api/v2/dags/{dag_id}/dagRuns", order_by="-run_after", limit=limit)
        return (got or {}).get("dag_runs", [])

    def tis(self, dag_id, run_id):
        out, offset = [], 0
        while True:
            got = self.get(f"/api/v2/dags/{dag_id}/dagRuns/{q(run_id)}/taskInstances", limit=100, offset=offset)
            page = (got or {}).get("task_instances", [])
            out += page
            offset += len(page)
            if not page or offset >= got.get("total_entries", 0):
                return out

    def xcom(self, dag_id, run_id, task_id, map_index=-1):
        got = self.get(f"/api/v2/dags/{dag_id}/dagRuns/{q(run_id)}/taskInstances/{task_id}/xcomEntries/return_value",
                       map_index=map_index, deserialize="true")
        return None if got is None else got.get("value")

    def asset(self, name):
        got = self.get("/api/v2/assets", name_pattern=name)
        for a in (got or {}).get("assets", []):
            if a["name"] == name:
                return a
        return None

    def asset_events(self, asset_id):
        got = self.get("/api/v2/assets/events", asset_id=asset_id, order_by="-timestamp", limit=100)
        return (got or {}).get("asset_events", [])


def q(run_id):
    return urllib.parse.quote(run_id, safe="")


API = Api()


def answers():
    f = HERE / "my_answers.py"
    if not f.exists():
        return {}
    try:
        return {k: v for k, v in runpy.run_path(str(f)).items() if k.startswith("Q")}
    except Exception as e:  # noqa: BLE001
        print(f"{RED}my_answers.py does not run: {e}{END}")
        return {}


ANS = answers()


def norm(v):
    return re.sub(r"\s+", " ", str(v if v is not None else "")).strip().lower().strip(".()")


def answer_choice(qid, good):
    v = norm(ANS.get(qid, ""))
    if not v:
        return False, f"write your answer in my_answers.py: {qid} = \"a\", \"b\" or \"c\""
    if v[:1] == good and (len(v) == 1 or not v[1].isalpha()):
        return True, "right"
    return False, "not this one: read the question again, then the folded hint in LAB.md"


def answer_number(qid, good, tol=0.0):
    raw = ANS.get(qid, "")
    if raw in ("", None):
        return False, f"write your answer in my_answers.py: {qid} = <a number>"
    try:
        v = float(str(raw).replace(",", "").replace("%", ""))
    except ValueError:
        return False, f"{qid} must be a number (no unit)"
    if good is None:
        return False, "the run this question is about is not done yet"
    return (True, "right") if abs(v - float(good)) <= tol else (False, "not the value we get: look again")


def answer_text(qid, good):
    v = norm(ANS.get(qid, ""))
    if not v:
        return False, f"write your answer in my_answers.py: {qid} = \"...\""
    return (True, "right") if v == norm(good) else (False, "not what the run shows: look again")


def host_path(container_path):
    p = str(container_path)
    return LAKE / p[len(CONTAINER_LAKE) + 1:] if p.startswith(CONTAINER_LAKE + "/") else Path(p)


def last_success(dag_id, pred=None):
    for r in API.runs(dag_id):
        if r["state"] == "success" and (pred is None or pred(r)):
            return r
    return None


def show(*a):
    if VERBOSE:
        print(GREY + "      " + " ".join(str(x) for x in a) + END)


def dag_or_hint(dag_id, file_name):
    d = API.dag(dag_id)
    if d is None:
        errs = (API.get("/api/v2/importErrors") or {}).get("import_errors", [])
        mine = [e for e in errs if e["filename"].endswith(file_name)]
        if mine:
            return None, f"{file_name} has an import error: {mine[0]['stack_trace'].strip().splitlines()[-1]}"
        return None, (f"no DAG '{dag_id}': save dags/{file_name}, wait 10 s; the @dag function must be called at the "
                      f"end of the file")
    return d, None


def need_tasks(dag_id, wanted, decorator="@task"):
    tasks = API.tasks(dag_id)
    missing = [t for t in wanted if t not in tasks]
    if missing:
        return False, f"task(s) missing: {', '.join(missing)} (the task id = the name of the @task function)"
    wrong = [t for t in wanted if not tasks[t].get("operator_name", "").startswith("@task")]
    if decorator and wrong:
        return False, f"{', '.join(wrong)}: write it as a TaskFlow function with @task (not an operator)"
    return True, f"tasks {', '.join(wanted)}"


def run_day(dag_id, r):
    return str((r.get("conf") or {}).get("day") or DAY1)


# ------------------------------------------------------------------ episodes
def ep0():
    steps = []
    try:
        v = API._call("GET", "/api/v2/version")
    except NotRunning:
        return [("0.1", False, f"Airflow does not answer on {BASE}: docker compose up -d, wait 1 minute "
                               "(docker compose ps: every service healthy)")]
    steps.append(("0.1", v and v.get("version") == "3.4.0",
                  f"Airflow {v.get('version')} answers on {BASE}" if v else "no version"))
    try:
        API.login()
        steps.append(("0.2", True, "logged in with airflow / airflow (REST API token)"))
    except Exception as e:  # noqa: BLE001
        return steps + [("0.2", False, f"login refused ({e}): did docker compose up airflow-init end with code 0?")]
    h = API._call("GET", "/api/v2/monitor/health", auth=False) or {}
    bad = [k for k in ("metadatabase", "scheduler", "triggerer", "dag_processor")
           if (h.get(k) or {}).get("status") != "healthy"]
    steps.append(("0.3", not bad, "scheduler, DAG processor, triggerer, database healthy" if not bad
                  else f"not healthy: {', '.join(bad)} (docker compose ps; docker compose logs airflow-{bad[0]})"))
    errs = (API.get("/api/v2/importErrors") or {}).get("import_errors", [])
    steps.append(("0.4", not errs, "no DAG import error" if not errs else
                  f"import error in {Path(errs[0]['filename']).name}: "
                  f"{errs[0]['stack_trace'].strip().splitlines()[-1]}"))
    steps.append(("0.5", LAKE.is_dir(), "./datalake exists (mounted as /home/airflow/datalake)" if LAKE.is_dir()
                  else "no ./datalake folder: run docker compose from this folder (where compose.yaml is)"))
    steps.append(("Q0.1",) + answer_choice("Q0_1", "b"))
    return steps


def ep1():
    d, hint = dag_or_hint("hello_velib", "ep1_hello_velib.py")
    if not d:
        return [("1.1", False, hint)]
    steps = [("1.1", True, "DAG hello_velib parsed")]
    ok, msg = need_tasks("hello_velib", ["say_hello", "shout", "write_to_lake"])
    steps.append(("1.2", ok, msg))
    tasks = API.tasks("hello_velib")
    bash = tasks.get("write_to_lake", {}).get("operator_name") == "@task.bash"
    up = set(tasks.get("say_hello", {}).get("downstream_task_ids", []))
    up2 = set(tasks.get("shout", {}).get("downstream_task_ids", []))
    steps.append(("1.3", bash and "shout" in up and "write_to_lake" in up2,
                  "write_to_lake is a @task.bash; say_hello -> shout -> write_to_lake" if bash and "shout" in up
                  and "write_to_lake" in up2 else
                  "write_to_lake must be @task.bash, and the chain say_hello -> shout -> write_to_lake comes from "
                  "calling write_to_lake(shout(say_hello()))"))
    r = last_success("hello_velib")
    if not r:
        steps.append(("1.4", False, "no successful run yet: switch the DAG on, press Trigger, open the Grid"))
        return steps + [("Q1.1",) + answer_choice("Q1_1", "b"), ("Q1.2",) + answer_choice("Q1_2", "b"),
                        ("Q1.3",) + answer_number("Q1_3", None)]
    show("run", r["dag_run_id"])
    steps.append(("1.4", ok, "a successful run with your three tasks" if ok else
                  "trigger the DAG again once the three tasks exist (the last run had none)"))
    shout = API.xcom("hello_velib", r["dag_run_id"], "shout")
    show("shout XCom:", shout)
    steps.append(("1.5", shout == "HELLO VÉLIB'", "shout returned HELLO VÉLIB'" if shout == "HELLO VÉLIB'" else
                  f"shout returned {shout!r}: say_hello returns \"hello vélib'\", shout returns message.upper()"))
    f = LAKE / "hello.txt"
    good = f.exists() and f.read_text(encoding="utf-8", errors="replace").strip() == "HELLO VÉLIB'"
    steps.append(("1.6", good, "datalake/hello.txt written by the container, seen on your laptop" if good else
                  "datalake/hello.txt missing or wrong: the bash command writes ~/datalake/hello.txt"))
    size = API.xcom("hello_velib", r["dag_run_id"], "write_to_lake")
    steps.append(("Q1.1",) + answer_choice("Q1_1", "b"))
    steps.append(("Q1.2",) + answer_choice("Q1_2", "b"))
    steps.append(("Q1.3",) + answer_number("Q1_3", size))
    return steps


def ep2():
    d, hint = dag_or_hint("velib_run_info", "ep2_velib_run_info.py")
    if not d:
        return [("2.1", False, hint)]
    city = (d.get("params") or {}).get("city", {})
    steps = [("2.1", city.get("value") == "Paris", "param city, default Paris" if city.get("value") == "Paris" else
              "add params={\"city\": Param(\"Paris\", type=\"string\")} to @dag(...)")]
    ok, msg = need_tasks("velib_run_info", ["describe_run"])
    steps.append(("2.2", ok, msg))
    r = last_success("velib_run_info", lambda r: (r.get("conf") or {}).get("city") == "Lyon")
    if not r:
        steps.append(("2.3", False, "no successful run with city = Lyon: Trigger -> fill the form "
                                    "(city: Lyon) -> Trigger"))
    else:
        info = API.xcom("velib_run_info", r["dag_run_id"], "describe_run") or {}
        show("describe_run XCom:", info)
        steps.append(("2.3", info.get("city") == "Lyon", "the run used city = Lyon" if info.get("city") == "Lyon"
                      else f"describe_run returned city {info.get('city')!r}: read params[\"city\"]"))
        import datetime as dt
        when = dt.datetime.fromisoformat((r.get("data_interval_end") or r["run_after"]).replace("Z", "+00:00"))
        try:
            from zoneinfo import ZoneInfo
            paris_day = when.astimezone(ZoneInfo("Europe/Paris")).strftime("%Y%m%d")
        except Exception:  # noqa: BLE001  (no tz database on this machine)
            paris_day = info.get("day")
        good = info.get("day") == paris_day
        steps.append(("2.4", good, f"day {paris_day} = the run's date in Paris time" if good else
                      f"day should be {paris_day}: data_interval_end or dag_run.run_after, in Europe/Paris"))
    steps.append(("Q2.1",) + answer_choice("Q2_1", "b"))
    steps.append(("Q2.2",) + answer_choice("Q2_2", "b"))
    return steps


def ep3():
    d, hint = dag_or_hint("velib_raw", "ep3_velib_raw.py")
    if not d:
        return [("3.1", False, hint)]
    ok, msg = need_tasks("velib_raw", ["fetch", "summary"])
    steps = [("3.1", ok, msg)]
    t = API.tasks("velib_raw").get("fetch", {})
    good = t.get("is_mapped") and (t.get("retries") or 0) >= 1
    steps.append(("3.2", bool(good), "fetch is mapped (.expand) and has retries" if good else
                  "fetch needs @task(retries=3, ...) and must be called with .partial(...).expand(feed=...)"))
    r = last_success("velib_raw")
    stations = None
    if not r:
        steps.append(("3.3", False, "no successful run yet: Trigger it (it needs internet; offline: "
                                    "python3 catchup.py 4 and go on with Episode 4)"))
    else:
        show("run", r["dag_run_id"])
        tis = [x for x in API.tis("velib_raw", r["dag_run_id"]) if x["task_id"] == "fetch"]
        good = len(tis) == 2 and all(x["state"] == "success" for x in tis)
        steps.append(("3.3", good, "2 mapped fetch instances (one per feed), both green" if good else
                      f"{len(tis)} fetch instance(s): expand over the 2 feeds of FEEDS"))
        summ = API.xcom("velib_raw", r["dag_run_id"], "summary") or {}
        show("summary XCom:", summ)
        stations = (summ.get("stations") or {}).get("station_status") if isinstance(summ, dict) else None
        good = isinstance(summ, dict) and summ.get("files") == 2 and (stations or 0) > 1000
        steps.append(("3.4", good, f"summary: 2 files, {stations} stations" if good else
                      "summary must return {\"files\": 2, \"stations\": {feed: count}}"))
        paths = []
        for x in tis:
            v = API.xcom("velib_raw", r["dag_run_id"], "fetch", x["map_index"]) or {}
            paths.append(host_path(v.get("path", "?")) if isinstance(v, dict) else Path("?"))
        good = len(paths) == 2 and all(p.is_file() and p.stat().st_size > 10_000 for p in paths)
        steps.append(("3.5", good, "both raw files are in datalake/raw/velib/" if good else
                      "raw files not found on your laptop: write under raw_folder(...) (lib/lake.py)"))
    steps.append(("Q3.1",) + answer_number("Q3_1", stations))
    steps.append(("Q3.2",) + answer_choice("Q3_2", "b"))
    steps.append(("Q3.3",) + answer_choice("Q3_3", "b"))
    return steps


def formatted_checks(day, prefix, r):
    """Checks of one successful velib_formatted run for `day`."""
    exp = EXPECTED[day]
    steps = []
    tis = [x for x in API.tis("velib_formatted", r["dag_run_id"]) if x["task_id"] == "to_parquet"]
    raw_n = len(list((LAKE / "raw/velib/StationStatus" / day).glob("*.json")))
    good = len(tis) == raw_n == exp["raw_files"]
    steps.append((f"{prefix}a", good, f"{len(tis)} mapped to_parquet instances = {raw_n} raw files" if good else
                  f"{len(tis)} mapped instances for {raw_n} raw files (expected {exp['raw_files']}): one per file"))
    summ = API.xcom("velib_formatted", r["dag_run_id"], "publish") or {}
    show("publish XCom:", summ)
    good = isinstance(summ, dict) and summ.get("files") == exp["files"] and summ.get("rows") == exp["rows"] \
        and list(summ.get("rejected") or []) == exp["rejected"]
    steps.append((f"{prefix}b", good, f"publish: {exp['files']} files, {exp['rows']:,} rows, 1 rejected" if good
                  else f"publish returned {summ}: expected files {exp['files']}, rows {exp['rows']}, "
                       f"rejected {exp['rejected']}"))
    a = API.asset("velib_status_formatted")
    evs = [e for e in API.asset_events(a["id"])] if a else []
    mine = [e for e in evs if e.get("source_run_id") == r["dag_run_id"]
            and str((e.get("extra") or {}).get("day")) == day]
    steps.append((f"{prefix}c", bool(mine), "asset event velib_status_formatted with extra day" if mine else
                  "no asset event with extra[\"day\"] from this run: @task(outlets=[STATUS_FORMATTED]) and "
                  "outlet_events[STATUS_FORMATTED].extra = summary"))
    fmt = [f for f in (LAKE / "formatted/velib/StationStatus" / day).glob("*.parquet")
           if not f.name.startswith("_catchup")]
    steps.append((f"{prefix}d", len(fmt) == exp["files"], f"{len(fmt)} Parquet files in formatted/ (no duplicates)"
                  if len(fmt) == exp["files"] else f"{len(fmt)} Parquet files in formatted/velib/StationStatus/{day}/ "
                                                   f"(expected {exp['files']})"))
    return steps


def ep4():
    raw = LAKE / "raw/velib/StationStatus" / DAY1
    n = len(list(raw.glob("*.json")))
    steps = [("4.1", n == EXPECTED[DAY1]["raw_files"], f"{n} raw files for {DAY1}" if n else
              f"no raw file for {DAY1}: python3 catchup.py 4 (stages the replay day)")]
    d, hint = dag_or_hint("velib_formatted", "ep4_velib_formatted.py")
    if not d:
        return steps + [("4.2", False, hint)]
    ok, msg = need_tasks("velib_formatted", ["list_raw_files", "to_parquet", "publish"])
    a = API.asset("velib_status_formatted")
    producer = a and any(p["dag_id"] == "velib_formatted" and p.get("task_id") == "publish"
                         for p in a.get("producing_tasks", []))
    steps.append(("4.2", ok and bool(producer), msg + ", publish produces velib_status_formatted" if ok and producer
                  else (msg if not ok else "publish needs @task(outlets=[STATUS_FORMATTED])")))
    r = last_success("velib_formatted", lambda r: run_day("velib_formatted", r) == DAY1)
    if not r:
        steps.append(("4.3", False, f"no successful run for day {DAY1}: switch velib_formatted on and Trigger it"))
    else:
        show("run", r["dag_run_id"])
        steps.append(("4.3", True, f"a successful run for {DAY1}"))
        steps += formatted_checks(DAY1, "4.4", r)
    steps.append(("Q4.1",) + answer_number("Q4_1", EXPECTED[DAY1]["raw_files"]))
    steps.append(("Q4.2",) + answer_text("Q4_2", EXPECTED[DAY1]["rejected"][0]))
    steps.append(("Q4.3",) + answer_choice("Q4_3", "a"))
    return steps


def usage_checks(day, prefix):
    exp = EXPECTED[day]
    steps = []
    for r in API.runs("velib_usage"):
        if r["state"] != "success" or r["run_type"] != "asset_triggered":
            continue
        if str(API.xcom("velib_usage", r["dag_run_id"], "pick_day")) == day:   # the API may return it as a number
            break
    else:
        hint = (f"no successful asset-triggered run of velib_usage for {day}: switch velib_usage on, then run "
                f"velib_formatted for {day}")
        return [(f"{prefix}{x}", False, hint if x == "a" else "needs the step above") for x in "abcd"]
    show("run", r["dag_run_id"])
    steps.append((f"{prefix}a", True, f"velib_usage ran by itself (asset triggered) for {day}"))
    top = API.xcom("velib_usage", r["dag_run_id"], "most_often_empty") or []
    show("most_often_empty XCom (first 2):", top[:2])
    good = len(top) == 10 and (top[0].get("station_id"), top[0].get("empty_pct")) == exp["top"]
    steps.append((f"{prefix}b", good, f"top station {exp['top'][0]}: {exp['top'][1]}% empty" if good else
                  "most_often_empty must return velib.records(top) of the 10 stations"))
    hours = API.xcom("velib_usage", r["dag_run_id"], "occupancy_by_hour") or []
    good = len(hours) == exp["hours"]
    if good and "peak_hour" in exp:
        peak = max(hours, key=lambda h: h["empty_pct"])
        good = (peak["hour"], peak["empty_pct"]) == (exp["peak_hour"], exp["peak_empty"])
    steps.append((f"{prefix}c", good, "occupancy_by_hour: 24 hours, Paris time" if good else
                  "occupancy_by_hour must return velib.records(table) of the 24 hours"))
    files = [LAKE / "usage/velibAnalysis" / t / day / "part-0.snappy.parquet"
             for t in ("StationsMostOftenEmpty", "OccupancyByHour")]
    good = all(f.exists() for f in files)
    steps.append((f"{prefix}d", good, "both usage tables are in datalake/usage/velibAnalysis/" if good else
                  "usage files missing: velib.write_table(..., usage_folder(<TableName>, day))"))
    return steps


def ep5():
    d, hint = dag_or_hint("velib_usage", "ep5_velib_usage.py")
    if not d:
        return [("5.1", False, hint)]
    sched = d.get("timetable_summary") == "Asset" or bool(d.get("asset_expression"))
    names = json.dumps(d.get("asset_expression") or {})
    good = sched and "velib_status_formatted" in names and not d.get("is_paused")
    steps = [("5.1", good, "velib_usage is scheduled by the asset velib_status_formatted and switched on" if good
              else ("switch velib_usage on (toggle)" if sched and "velib_status_formatted" in names else
                    "use schedule=[STATUS_FORMATTED] in @dag(...)"))]
    ok, msg = need_tasks("velib_usage", ["pick_day", "most_often_empty", "occupancy_by_hour"])
    steps.append(("5.2", ok, msg))
    steps += usage_checks(DAY1, "5.3")
    steps.append(("Q5.1",) + answer_choice("Q5_1", "b"))
    steps.append(("Q5.2",) + answer_number("Q5_2", EXPECTED[DAY1]["top"][1], tol=0.05))   # one decimal, as the → line says
    steps.append(("Q5.3",) + answer_number("Q5_3", EXPECTED[DAY1]["peak_hour"]))
    return steps


def ep6():
    steps = []
    ok_runs = [r for r in API.runs("velib_formatted")
               if r["state"] == "success" and run_day("velib_formatted", r) == DAY1]
    fmt = [f for f in (LAKE / "formatted/velib/StationStatus" / DAY1).glob("*.parquet")
           if not f.name.startswith("_catchup")]
    good = len(ok_runs) >= 2 and len(fmt) == EXPECTED[DAY1]["files"]
    steps.append(("6.1", good, f"{len(ok_runs)} successful runs for {DAY1}, still {len(fmt)} files: safe to re-run"
                  if good else f"{len(ok_runs)} successful run(s) for {DAY1}: run it once more (Trigger), "
                               f"then count the files"))
    r = last_success("velib_formatted", lambda r: run_day("velib_formatted", r) == DAY2)
    if not r:
        steps.append(("6.2", False, f"no successful velib_formatted run for {DAY2}: Trigger with day = {DAY2}"))
    else:
        sub = formatted_checks(DAY2, "6.2", r)
        good = all(s[1] for s in sub)
        steps.append(("6.2", good, f"{DAY2} formatted: {EXPECTED[DAY2]['files']} files, "
                                   f"{EXPECTED[DAY2]['rows']:,} rows, asset event" if good else
                      next(s[2] for s in sub if not s[1])))
    sub = usage_checks(DAY2, "6.3")
    good = all(s[1] for s in sub)
    steps.append(("6.3", good, f"velib_usage ran for {DAY2} by itself: top station {EXPECTED[DAY2]['top'][0]}"
                  if good else next(s[2] for s in sub if not s[1])))
    d = API.dag("velib_raw") or {}
    sched = [r for r in API.runs("velib_raw") if r["run_type"] == "scheduled" and r["state"] == "success"]
    good = (d.get("timetable_summary") or "").strip() == "*/5 * * * *" and len(sched) >= 2
    steps.append(("6.4", good, f"velib_raw runs every 5 minutes ({len(sched)} scheduled runs)" if good else
                  "velib_raw: schedule=\"*/5 * * * *\", switch it on, wait for 2 scheduled runs (10 min)"))
    steps.append(("Q6.1",) + answer_choice("Q6_1", "b"))
    steps.append(("Q6.2",) + answer_number("Q6_2", EXPECTED[DAY2]["top"][0]))
    return steps


EPISODES = [("Episode 0: the stack", ep0), ("Episode 1: first TaskFlow DAG", ep1),
            ("Episode 2: params and run dates", ep2), ("Episode 3: raw layer, retries, mapping", ep3),
            ("Episode 4: formatted layer, mapping per file, asset", ep4),
            ("Episode 5: usage, scheduled by an asset", ep5), ("★ Episode 6: re-run, second day, schedule", ep6)]
CORE = 6   # Episodes 0-5; Episode 6 is "go further"
# every step id of each episode: a step that could not be reached (an earlier step failed) is shown as ✗,
# so the counts and percentages do not move while you work
STEP_IDS = [
    ["0.1", "0.2", "0.3", "0.4", "0.5", "Q0.1"],
    ["1.1", "1.2", "1.3", "1.4", "1.5", "1.6", "Q1.1", "Q1.2", "Q1.3"],
    ["2.1", "2.2", "2.3", "2.4", "Q2.1", "Q2.2"],
    ["3.1", "3.2", "3.3", "3.4", "3.5", "Q3.1", "Q3.2", "Q3.3"],
    ["4.1", "4.2", "4.3", "4.4a", "4.4b", "4.4c", "4.4d", "Q4.1", "Q4.2", "Q4.3"],
    ["5.1", "5.2", "5.3a", "5.3b", "5.3c", "5.3d", "Q5.1", "Q5.2", "Q5.3"],
    ["6.1", "6.2", "6.3", "6.4", "Q6.1", "Q6.2"],
]


def pad(i, steps):
    got = {s[0]: s for s in steps}
    return [got.get(sid, (sid, False, "do the step above first")) for sid in STEP_IDS[i]] + \
        [s for s in steps if s[0] not in STEP_IDS[i]]


def catchup_marker():
    f = LAKE / "formatted/velib/StationStatus" / DAY1 / "_CATCHUP"
    return f.exists()


def bar(done, total, width=24):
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


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("-")]
    only = int(args[0]) if args and args[0].isdigit() else None
    totals = {"core": [0, 0], "star": [0, 0]}
    for i, (title, fn) in enumerate(EPISODES):
        if only is not None and i != only:
            continue
        print(f"\n{BOLD}{title}{END}")
        try:
            steps = fn()
        except NotRunning:
            steps = [(f"{i}.1", False, f"Airflow does not answer on {BASE}: stopped (docker compose up -d, Episode 0) "
                                       f"or busy with many tasks (wait until the run ends, then check again)")]
        except urllib.error.HTTPError as e:
            steps = [(f"{i}.1", False, f"REST API error {e.code} on {e.url}")]
        steps = pad(i, steps)
        done = 0
        for sid, ok, msg in steps:
            if ok:
                done += 1
                print(f"  {GREEN}✓ {sid:5}{END} Well done: {msg}")
            else:
                print(f"  {RED}✗ {sid:5}{END} {msg}")
        print(f"  Episode {i}: {done} / {len(steps)} checks right · {len(steps) - done} ✗ (wrong or not done yet)")
        nxt = f"go to Episode {i + 1}" if i + 1 < len(EPISODES) else "the lab is complete"
        print("  " + verdict_line(f"Episode {i}", done, len(steps), nxt))
        key = "core" if i < CORE else "star"
        totals[key][0] += done
        totals[key][1] += len(steps)
    if catchup_marker():
        print(f"\n{GREY}↺ day {DAY1} formatted by catchup.py 5 (not your Episode 4): Episode 4 steps are not "
              f"counted until your own DAG writes it.{END}")
    if only is None:
        d, t = totals["core"]
        print(f"\n{BOLD}Core (Episodes 0-5): {bar(d, t)} {d} / {t} checks right · {t - d} ✗{END}")
        print(BOLD + verdict_line("Core (Episodes 0-5)", d, t, "go further with Episode 6 (★)") + END)
        d2, t2 = totals["star"]
        print(f"★ Go further (Episode 6): {d2} / {t2}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
