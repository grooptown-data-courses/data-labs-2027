# Airflow lab: the Vélib' pipeline in Airflow 3

You build the data pipeline of a bike-sharing operator with **Airflow 3.4**: you fetch the live feed of
**Vélib' Métropole** (Paris), store it in a data lake (`raw` → `formatted` → `usage`) and let Airflow run every
step in the right order, again and again, safely. You write modern Airflow 3 code: the **TaskFlow API**
(`@dag`, `@task`, `@task.bash`), values passed between tasks, **params**, **retries**, **dynamic task mapping**
(`.partial()` / `.expand()`) and **assets** (a DAG that starts when the data it needs is ready).

```text
 Episode 3  velib_raw        live feed ──► raw/velib/StationStatus/<day>/station_status_<HHMMSS>.json
                             (one mapped task per feed, retries)
 Episode 4  velib_formatted  raw day ──► one mapped task per file ──► formatted/velib/StationStatus/<day>/*.parquet
                                                                   └─► asset event "velib_status_formatted"
 Episode 5  velib_usage      scheduled by that asset ──► usage/velibAnalysis/StationsMostOftenEmpty/<day>/
                                                     └─► usage/velibAnalysis/OccupancyByHour/<day>/
```

| Episode | What you learn | Time |
|---|---|---|
| 0. The stack | the Airflow components, the UI, the REST API | 15 min (+ downloads at home) |
| 1. First DAG | `@dag`, `@task`, return values (XCom), `@task.bash` | 15 min |
| 2. Params and dates | `Param`, the trigger form, the date of a run | 10 min |
| 3. Raw layer | `requests` in a task, `retries`, `.partial().expand()` | 20 min |
| 4. Formatted layer | mapping over files known at run time, outlets, asset events | 25 min |
| 5. Usage | `schedule=[asset]`, `triggering_asset_events` | 20 min |
| ★ 6. Go further | re-run safely, a second day, a cron schedule | 30 min |

**How to work.** Each episode has a starter file in `dags/` with `TODO` lines: write the code, save, wait
10 seconds (Airflow reads the folder), switch the DAG on, trigger it, look at the result in the UI. Then:

```bash
python3 check.py 1        # checks Episode 1: a green ✓ per step, a red ✗ with a hint
python3 check.py          # every episode, and your overall progress
```

Questions: write your answer in `my_answers.py` (a letter, a number or a short text); `check.py` checks them
too. When you tried, open `ANSWERS.md` (one folded answer per question). Stuck because an earlier episode
does not work? `python3 catchup.py 4` or `5` puts the lake in the state the next episode needs (it asks
first and never touches your DAG files). The data code (`dags/lib/velib.py`, pandas) is given: this lab is
about **orchestration**.

---

## Episode 0: the stack

### 0.1 Before the session, at home (downloads: about 3 GB)
1. **Python 3.9+** for the check scripts: `python3 --version`. Windows: work in the **Ubuntu (WSL 2)**
   terminal, in your Linux home folder (`~`), **not** under `/mnt/c/...` (slow, and the permissions break).
2. **Docker Desktop** (Mac, Windows) or **Docker Engine + Compose plugin** (Linux). Give Docker **at least
   6 GB of memory** (*Settings → Resources*): Airflow needs 4 GB, 8 GB recommended.
3. In this folder (the one with `compose.yaml`):
   ```bash
   echo "AIRFLOW_UID=$(id -u)" > .env    # Linux and WSL: the files of datalake/ belong to you, not to root
   docker compose pull                   # Airflow 3.4.0 (Python 3.12), PostgreSQL 19, Redis 7.2
   python3 check_env.py                  # -> READY
   ```

<details><summary>Hint: check_env.py is not READY</summary>

- `Docker is installed but not running`: start Docker Desktop and wait for *Engine running*.
- `images not pulled yet`: run `docker compose pull` again (a Wi-Fi cut stops it; it resumes).
- `GB of memory for Docker`: Docker Desktop → *Settings* → *Resources* → *Memory* → 6 GB → *Apply & restart*.
- `Docker Compose ... (2.24 or newer)`: update Docker Desktop.
</details>

### 0.2 Start Airflow (in class)
```bash
docker compose up airflow-init     # creates the database and the user; ends with "exited with code 0"
docker compose up -d               # starts the stack in the background
docker compose ps                  # after about a minute: every service "(healthy)"
```
Open **http://localhost:8080** and log in with **airflow / airflow** (a local account: never expose this stack to
a network). The DAG list is empty: your DAGs come next.

`compose.yaml` is the **official** Compose file of Airflow 3.4.0, with a few lines marked `# lab:`:

| Line | Why |
|---|---|
| `postgres:19`, volume at `/var/lib/postgresql` | the metadata database runs on the latest PostgreSQL; PostgreSQL 18 and later keep their data under that folder |
| `apache/airflow:3.4.0-python3.12` | the image you pulled (the default tag is a Python 3.13 image, a second download) |
| `./datalake:/home/airflow/datalake` | the **data lake**: tasks write into `~/datalake` inside the containers, you see the files in `./datalake` |
| `LOAD_EXAMPLES: 'false'` | only your DAGs in the list |
| `REFRESH_INTERVAL: '10'`, `MIN_FILE_PROCESS_INTERVAL: '10'` | a new or edited DAG file is read within 10 s (any `airflow.cfg` setting can be given as `AIRFLOW__{SECTION}__{KEY}`) |
| `127.0.0.1:${AIRFLOW_PORT:-8080}:8080` | the UI is reachable from this laptop only; port 8080 taken? `echo "AIRFLOW_PORT=8081" >> .env`, `docker compose up -d`, open http://localhost:8081 |

The components you just started (the lecture's architecture slide, on your laptop):

| Service | Role |
|---|---|
| `airflow-apiserver` | the UI and the REST API (`/api/v2`), port 8080 |
| `airflow-scheduler` | decides which task runs when, and queues it |
| `airflow-dag-processor` | reads your Python files in `dags/` and stores the DAGs in the database |
| `airflow-worker` | **runs the code of your tasks** (Celery worker, takes tasks from Redis) |
| `airflow-triggerer` | waits for external events without holding a worker slot |
| `postgres` | the metadata database: DAGs, runs, task states, XComs, asset events |
| `redis` | the queue between the scheduler and the workers |

Notes:
- `docker compose down` stops the stack and **keeps** the database; `docker compose up -d` restarts it.
  `docker compose down -v` also deletes the database (a clean start). `dags/` and `datalake/` stay on your laptop.
- Something is wrong? `docker compose logs airflow-dag-processor` (your DAG files), `airflow-scheduler`,
  `airflow-worker` (your task code).
- The `airflow` command runs in a container: `docker compose exec airflow-worker airflow version` → `3.4.0`.

### 0.3 Your editor (optional: removes the red underlines)
Airflow runs in Docker; your editor only needs the **Task SDK** (`airflow.sdk`) to understand the imports.
It needs Python **3.11 or newer**: check first with `python3 --version` (macOS stock Python is 3.9:
`brew install python@3.12`, then use `python3.12`).
```bash
python3.12 -m venv .venv
.venv/bin/pip install "apache-airflow-task-sdk==1.4.0" pandas requests
```
Then choose `.venv/bin/python` as the interpreter of this folder (PyCharm: *Add Interpreter → Existing*; VS Code:
*Python: Select Interpreter*) and mark `dags/` as a sources root (PyCharm: right-click → *Mark Directory as →
Sources Root*), like Airflow does in the containers.

```bash
python3 check.py 0
```

**Q0.1** Which component runs the Python code of your tasks? (a) the scheduler (b) the worker (c) the API server

<details><summary>Hint</summary>

Look at the table of components: one service decides *when*, another one *runs*.
</details>

---

## Episode 1: a first DAG with TaskFlow
**Goal:** a DAG `hello_velib` with three tasks that pass a value to each other.

```python
@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="Europe/Paris"), catchup=False)
def hello_velib():                       # the function name is the DAG id

    @task
    def say_hello() -> str:
        return "hello vélib'"             # a returned value is an XCom

    ...

hello_velib()                            # calling the @dag function registers the DAG
```

- A function decorated with **`@task`** is a task; its **name is the task id**.
- The value it **returns** is stored by Airflow (an **XCom**) and given to the task that takes it as an argument.
- **Calling** a task with the result of another one creates the dependency: `shout(say_hello())` means
  `say_hello` runs first. No `>>` needed (it still exists, for tasks that exchange no data: `a >> b`).
- **`@task.bash`**: the function **returns a shell command**; Airflow runs it, and the last line it prints is
  the XCom.

**Your turn**: open `dags/ep1_hello_velib.py` and do TODO 1.a to 1.d. Save.

1. Open http://localhost:8080/dags: `hello_velib` appears within 10 s (tag `velib-lab`). Red banner *DAG import
   errors* at the top? Click it: Python tells you the file and the line.
2. Open http://localhost:8080/dags/hello_velib, switch the DAG **on** (toggle), press **Trigger**, then
   **Trigger** again in the form.
3. The **Grid** shows one column per run and one row per task. Click `shout` in the run: **Logs** shows
   `received: hello vélib'`, **XCom** shows its return value. Click `write_to_lake`: what is its XCom?
4. On your laptop: `cat datalake/hello.txt`. A container wrote it, you read it: the lake is mounted.

```bash
python3 check.py 1
```

<details><summary>Hint: the three tasks</summary>

`say_hello` returns a string; `shout(message: str) -> str` prints `message` and returns `message.upper()`.
The `@task.bash` function returns the command as an f-string:
`f'echo "{message}" > ~/datalake/hello.txt && wc -c < ~/datalake/hello.txt'`.
<details><summary>Still stuck after 3 minutes</summary>

The last line of the DAG function, instead of `pass`: `write_to_lake(shout(say_hello()))`.
</details>
</details>

<details><summary>Reading other people's code: the same DAG with an operator</summary>

Much existing code builds tasks with **operator classes** instead of decorators. `say_hello` and `shout`
would look like this (same DAG, same result; the return value is passed by hand with a template):
```python
from airflow.providers.standard.operators.python import PythonOperator

def _say_hello():
    return "hello vélib'"

def _shout(message):
    return message.upper()

say_hello = PythonOperator(task_id="say_hello", python_callable=_say_hello)
shout = PythonOperator(task_id="shout", python_callable=_shout,
                       op_kwargs={"message": "{{ ti.xcom_pull(task_ids='say_hello') }}"})
say_hello >> shout
```
TaskFlow writes the same thing with less code, and the data flow *is* the dependency. Operators stay useful
for ready-made integrations (a provider's `SQLExecuteQueryOperator`, `KubernetesPodOperator`...): you can mix
both in one DAG.
</details>

**Q1.1** Where does the value returned by `say_hello` go before `shout` receives it?
(a) in the memory of the worker (b) in the metadata database, as an XCom (c) in a file of the lake

**Q1.2** What makes `shout` run after `say_hello`?
(a) the order of the functions in the file (b) passing the result of one as the argument of the other
(c) the alphabetical order of the task ids

**Q1.3** What is the XCom of `write_to_lake`? (a number)

<details><summary>Hint for Q1.3</summary>

`wc -c` counts **bytes**, not characters. How many bytes does `É` take in UTF-8? Do not forget the newline
`echo` adds.
</details>

---

## Episode 2: params and the date of a run
**Goal:** a DAG `velib_run_info` that takes a **param** (`city`) from the trigger form and tells which date the
run is about.

- `params={"city": Param("Paris", type="string")}` in `@dag(...)`: the trigger form gets a `city` field with a
  default value, checked against its type. One DAG, many inputs.
- A task asks Airflow for **context values by name**: `def describe_run(params=None, dag_run=None,
  data_interval_end=None)`. Airflow fills them.
- **The date that matters is the run's date, never the machine clock.** A scheduled run covers a *data
  interval* (for example 10:00 to 10:05): `data_interval_end` is its end. A run started from the trigger form
  gets the **Logical Date** of the form (default: now) as its interval. A run started without a logical date
  (from the REST API or `airflow dags trigger`, as tools and other DAGs do) has **no data interval**: `None`.
  `dag_run.run_after` (when the run was asked for) is always set, hence `data_interval_end or dag_run.run_after`.

**Your turn**: `dags/ep2_velib_run_info.py`, TODO 2.a to 2.d. Then on http://localhost:8080/dags/velib_run_info:
switch it on, press **Trigger**, set **city** to `Lyon` in the form, **Trigger**. Read the XCom of `describe_run`.

```bash
python3 check.py 2
```

<details><summary>Hint</summary>

`when = data_interval_end or dag_run.run_after`: `or` takes the second value when the first one is `None`.
`params["city"]` is the value of this run.
<details><summary>Still stuck after 3 minutes</summary>

```python
when = data_interval_end or dag_run.run_after
paris = pendulum.instance(when).in_tz("Europe/Paris")
return {"city": params["city"], "run_type": dag_run.run_type.value,
        "data_interval_end": str(data_interval_end), "day": paris.format("YYYYMMDD")}
```
</details>
</details>

**Q2.1** In the run you started from the trigger form, what is `data_interval_end`?
(a) `None` (b) the Logical Date shown in the form (c) the `start_date` of the DAG

**Q2.2** Why name the lake folders with the run's date rather than `datetime.now()`?
(a) it is faster (b) a retry, or a re-run of a past day, writes into the same folder again
(c) `datetime.now()` is not allowed in a task

---

## Episode 3: the raw layer (an API call, retries, mapping)
**Goal:** a DAG `velib_raw` that stores the two live Vélib' feeds, untouched, in
`raw/velib/<TableName>/<yyyymmdd>/`.

The source is free, needs **no account and no key**, and is live: the open data of Vélib' Métropole in **GBFS**
(General Bikeshare Feed Specification, the standard of most bike-sharing systems). Look at it:
```bash
curl -s https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/gbfs.json | python3 -m json.tool | head -30
curl -s https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status.json | python3 -m json.tool | head -40
```
- `station_status.json`: the **live** state of every station (bikes and free docks now), changes every minute.
- `station_information.json`: the **static** description (name, position, capacity), almost never changes.
  Two change rates, two schemas: two `{TableName}` folders (`StationStatus`, `StationInformation`).

New Airflow notions:
- **`@task(retries=3, retry_delay=pendulum.duration(seconds=20))`**: when the task fails (the API answers
  503, the network drops), Airflow waits and runs it again, up to 3 more times. `response.raise_for_status()`
  turns an HTTP error into an exception, so the task really fails.
- **Dynamic task mapping**: `fetch.partial(base_url=VELIB_URL).expand(feed=["station_status",
  "station_information"])` creates **one task instance per feed** at run time. `.partial()` = the same value for
  every instance, `.expand()` = one instance per value. In the Grid a mapped task is marked `fetch [ ]`.
- A task that receives the results of a mapped task (`summary(results)`) gets **the list** of their XComs.
- The XCom is a **small dict** (path, size, count): the data itself goes to the lake.

**Your turn**: `dags/ep3_velib_raw.py`, TODO 3.a to 3.f. Switch `velib_raw` on, trigger it. In the Grid, click
the `fetch [ ]` cell of your run: the page shows `fetch [2]`, and its **Task Instances [2]** tab lists one
instance per feed (map index 0 and 1), each with its own logs. Then `ls -lh datalake/raw/velib/*/*/`.

```bash
python3 check.py 3
```

<details><summary>Hint</summary>

```python
response = requests.get(base_url + feed + ".json", timeout=30)
response.raise_for_status()
path = folder / f"{feed}_{when.format('HHmmss')}.json"
path.write_bytes(response.content)          # raw = the bytes as received
```
The number of stations: `len(response.json()["data"]["stations"])`.
<details><summary>Still stuck after 3 minutes</summary>

`summary` returns `{"files": len(results), "stations": {r["feed"]: r["stations"] for r in results}}`, and the
end of the DAG function is:
```python
fetched = fetch.partial(base_url=VELIB_URL).expand(feed=list(FEEDS))
summary(fetched)
```
</details>
</details>

<details><summary>No internet in the room, or the feed is down?</summary>

Episode 3 needs the live feed. Skip it: `python3 stage_replay.py` puts two recorded days in the lake, and
Episodes 4 to 6 work on them. Come back to Episode 3 later.
</details>

**Q3.1** How many stations are in your `station_status` file? (a number: the XCom or the log tells you)

**Q3.2** The API answers *HTTP 503* once. What does `retries=3` do?
(a) the DAG run fails at once (b) the task waits `retry_delay`, runs again, up to 3 more times, and fails only
if every try fails (c) Airflow waits for the API forever

**Q3.3** In `fetch.partial(base_url=...).expand(feed=[...])`, which argument creates one task instance per
value? (a) `base_url` (b) `feed`

---

## Episode 4: the formatted layer (one mapped task per file, an asset)
> **Same layer, two names:** `formatted` here = `fmt` in the data lake deck (raw → fmt → agg → usage); this lab goes from `formatted` straight to `usage`, so its usage step also does the join.

**Goal:** a DAG `velib_formatted` that turns **every raw file of a day** into a Parquet file, then announces
"the formatted day is ready" with an **asset event**.

**4.1 Put a full recorded day in the lake** (two days of polls, one every 5 minutes, 16 and 17 November 2026):
```bash
python3 stage_replay.py
```
→ `StationStatus/20261116: 293 files`. These are real answers of the feed, kept untouched; a few calls were
retried (the same poll stored twice) and one file is truncated, as a broken answer would be.

New Airflow notions:
- **Mapping over a list known only at run time**: `list_raw_files()` returns the file names of the day;
  `to_parquet.expand(file_name=list_raw_files())` creates one instance per file: 293 tasks, run 16 at a time
  (`max_active_tasks=16`). A DAG file cannot know this number when it is parsed: mapping is decided at run time.
- **A bad file must not stop the day**: `to_parquet` catches the `ValueError` of a broken file and reports it.
- **Assets**: `lib/lake.py` declares `STATUS_FORMATTED = Asset(name="velib_status_formatted", uri=...)`.
  A task with **`outlets=[STATUS_FORMATTED]`** emits an **asset event** each time it succeeds, and
  `outlet_events[STATUS_FORMATTED].extra = {...}` attaches information to that event (here the day and the
  counts). Episode 5 starts from this event.
- **Param with a pattern**: `day` is checked against `^\d{8}$` in the trigger form.

**Your turn**: `dags/ep4_velib_formatted.py`, TODO 4.a to 4.e. Switch `velib_formatted` on and trigger it (keep
`day` = `20261116`). Watch the Grid: `to_parquet [ ]` runs its instances in about a minute (click its cell: **Task Instances [N]**) (the DAG page also lists the **Created Asset Events**). Open the asset view
http://localhost:8080/assets, then `velib_status_formatted`: the event and its extra.

```bash
python3 check.py 4
```

<details><summary>Hint</summary>

`list_raw_files`: `files = sorted(p.name for p in folder.glob("*.json"))`, then
`if not files: raise FileNotFoundError(...)`. `to_parquet`:
```python
try:
    rows = velib.raw_to_formatted(raw_folder("StationStatus", day) / file_name, target)
except ValueError as error:
    print(f"REJECTED {file_name}: {error}")
    return {"file": file_name, "rows": 0, "rejected": True}
return {"file": file_name, "rows": rows, "rejected": False}
```
<details><summary>Still stuck after 3 minutes</summary>

`@task(outlets=[STATUS_FORMATTED])` above `def publish(...)`, the line
`outlet_events[STATUS_FORMATTED].extra = summary` before `return summary`, and at the end of the DAG function:
`publish(to_parquet.expand(file_name=list_raw_files()))`.
</details>
</details>

**Q4.1** How many mapped `to_parquet` instances ran for `20261116`? (a number)

**Q4.2** Which file was rejected? (its file name, e.g. `station_status_123000.json`)

**Q4.3** `to_parquet` returns `{"file", "rows", "rejected"}`, not the DataFrame. Why?
(a) an XCom is stored in the metadata database: keep it small, the data stays in the lake
(b) Airflow forbids pandas in tasks (c) it is faster to compute

---

## Episode 5: the usage layer, scheduled by an asset
**Goal:** a DAG `velib_usage` that **starts by itself** when the formatted day is ready, and answers two
questions of the operator: *which stations are empty most often?* and *how full is the network, hour by hour?*

- **`schedule=[STATUS_FORMATTED]`**: no clock. The DAG runs after each asset event of `velib_status_formatted`
  (data-aware scheduling). Several assets: `schedule=(asset_a & asset_b)` waits for both, `|` for either.
- **`triggering_asset_events`**: the events that started this run, with their `extra`. `pick_day` reads the day
  the producer wrote: the consumer needs no param.
- Two tasks that take the same input and do not depend on each other **run in parallel**.
- The usage tasks also have `outlets=[VELIB_USAGE]`: the next consumer (a dashboard, an export) could start
  from them.

**Your turn**: `dags/ep5_velib_usage.py`, TODO 5.a to 5.d. Then:
1. Switch `velib_usage` **on** (http://localhost:8080/dags/velib_usage). It does not run yet: no new event.
2. Trigger `velib_formatted` again (day `20261116`). When `publish` turns green, `velib_usage` starts by itself:
   its run type is **asset triggered**. In http://localhost:8080/assets you see the producer and the consumer.
3. Read the logs of `most_often_empty` and `occupancy_by_hour`; the tables are also in
   `datalake/usage/velibAnalysis/`.

```bash
python3 check.py 5
```

<details><summary>Hint</summary>

TODO 5.a: `schedule=[STATUS_FORMATTED]`. TODO 5.b:
```python
events = triggering_asset_events[STATUS_FORMATTED]
print("started by", len(events), "event(s):", [e.extra for e in events])
return events[-1].extra["day"]
```
<details><summary>Still stuck after 3 minutes</summary>

Copy `most_often_empty`, rename it `occupancy_by_hour`, call `velib.occupancy_by_hour(polls)` and write to
`usage_folder("OccupancyByHour", day)`. End of the DAG function:
```python
day = pick_day()
most_often_empty(day)
occupancy_by_hour(day)
```
</details>
</details>

<details><summary>Episode 4 does not work and you are stuck?</summary>

`python3 catchup.py 5` formats the day for you (one marked file, not counted as your work) and posts an asset
event through the REST API: `velib_usage` starts if it is switched on and its `schedule` is written.
</details>

**Q5.1** What starts `velib_usage`? (a) a cron schedule (b) the asset event emitted by `publish` of
`velib_formatted` (c) you, with Trigger

**Q5.2** On 20261116, what share of its polls was the top station empty? (`empty_pct`, a number)

**Q5.3** On 20261116, at which hour (Paris time) are the most stations empty? (a number, 0 to 23)

---

## ★ Episode 6: go further
1. **Run it again, safely.** Airflow retries failed tasks, and you will often re-run a day. Trigger
   `velib_formatted` once more for `20261116` (or, in the Grid, select the run → **Clear**). Count the files:
   `ls datalake/formatted/velib/StationStatus/20261116 | wc -l`. Still 292? Each output file has a **fixed
   name** derived from its input, so a second run **overwrites** the same files.
2. **A second day, with no code change.** Trigger `velib_formatted` with `day` = `20261117` in the form.
   `velib_usage` follows by itself (the event carries the day). Which station is the top one?
3. **A schedule.** In `ep3_velib_raw.py` set `schedule="*/5 * * * *"` (cron: every 5 minutes), keep the DAG on,
   and let it run while you work: after 10 minutes you have a **time series** of polls, the material of the
   usage layer. With `catchup=False` Airflow does not create the runs of the past since `start_date`.
4. **Test without the UI** (not checked): `docker compose exec airflow-worker airflow dags list-import-errors`
   (empty = every file parses) and `docker compose exec airflow-worker airflow dags test hello_velib` (runs the
   whole DAG in one process, prints the logs: handy while you write a DAG). It is a real run: it shows in the
   Grid, gets a logical date (a run from the trigger form has none), and on `velib_formatted` it emits the asset
   event, so `velib_usage` starts too.

```bash
python3 check.py 6
```

**Q6.1** Your task writes the day's table. Which write is safe to retry? (a) **append** to the folder
(b) **overwrite** the day's files (same names)

<details><summary>Hint for Q6.1</summary>

Imagine the task succeeds, then you *Clear* it: what does the folder contain after the second run, in each
case?
</details>

**Q6.2** Which `station_id` is empty most often on 20261117? (a number)

---

## When you are done
- `python3 check.py` → your overall progress. Keep `dags/` and `my_answers.py`: they are your work.
- `docker compose down` stops the stack (the database and the lake stay); `docker compose down -v` also deletes
  the database. Delete `datalake/` by hand if you need the space.
- In the project, your DAGs follow the same pattern: raw → formatted → usage, one asset per layer, retries on
  every call to the outside world, small XComs, outputs safe to re-run.
