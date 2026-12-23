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

**How to work.** Each step below first tells you what we build and why, defines each new word where it first
appears, then gives what to type or click (the code skeleton is already in the starter file) and what you should
see when it worked, *before* you run the checker. Each episode has a
starter file in `dags/` with `TODO` lines: the DAG, its imports and its decorators are written, you fill the
blanks. Save, wait 10 seconds (Airflow reads the folder), switch the DAG on, trigger it, look at the result in
the UI. Then:

```bash
python3 check.py 1        # checks Episode 1: a green ✓ per step, a red ✗ with a hint
python3 check.py          # every episode, and your overall progress
```

`check.py` ends each episode with two lines: the counts (`9 / 9 checks right · 0 ✗`), then
`Episode 1: 100% right · ✓ done, go to Episode 2` (or `✗ not done yet` and what to fix).

Questions: write your answer in `my_answers.py`; `check.py` checks them too. Each question says its **answer
format** on a `→` line, here and in `my_answers.py` (one letter in quotes, a number without quotes, a file name in
quotes), with an example that is never the answer. When you tried, open `ANSWERS.md` (one folded answer per question). Stuck because an earlier episode
does not work? The catch-up puts the lake in the state the next episode needs (it asks first and never touches
your DAG files); here for Episode 4 (or 5):
```bash
python3 catchup.py 4
```
 The data code (`dags/lib/velib.py`, pandas) is given: this lab is
about **orchestration**.

---

## Episode 0: the stack

### Step 0.1 · Before the session, at home (downloads: about 3 GB)

> **Your laptop cannot do it?** Route 2 is **GitHub Codespaces**, in the browser, same commands and same check: on the page of the
> student repository, *Code > Codespaces > Create codespace on main*, then in its terminal:
>
> ```bash
> bash .devcontainer/setup_lab.sh airflow-velib-2027
> ```
>
> then the `cd` and `source` lines it prints (README of the student repository, §2; stop the codespace when you
> are done).

We want Docker and the Airflow images on your laptop before class, so the session starts with Airflow, not with a
3 GB download on the school Wi-Fi. The stack is described by **Docker Compose**: one file (`compose.yaml`) that
describes several containers and starts them together. Each container starts from an **image**, the frozen content
of a container (here Airflow 3.4.0 with Python 3.12, PostgreSQL 19, Redis 7.2); `docker compose pull` downloads
them once.

Prepare your laptop in three moves:
1. **Python 3.9+** for the check scripts. Windows: work in the **Ubuntu (WSL 2)**
   terminal, in your Linux home folder (`~`), **not** under `/mnt/c/...` (slow, and the permissions break).
   ```bash
   python3 --version
   ```
2. **Docker Desktop** (Mac, Windows) or **Docker Engine + Compose plugin** (Linux). Give Docker **at least
   6 GB of memory** (*Settings → Resources*): Airflow needs 4 GB, 8 GB recommended.
3. In this folder (the one with `compose.yaml`):
   ```bash
   echo "AIRFLOW_UID=$(id -u)" > .env    # Linux and WSL: the files of datalake/ belong to you, not to root
   docker compose pull                   # Airflow 3.4.0 (Python 3.12), PostgreSQL 19, Redis 7.2
   python3 check_env.py                  # -> READY
   ```

You should see `docker compose pull` end with every image `Pulled`, and `check_env.py` end with **`READY`**.

**Other Docker stacks still running?** `python3 check_env.py` lists the containers of other labs that are still up (they share Docker's memory with this lab, with the memory each one uses) and asks `Stop these N other containers to free memory for this lab? [y/N]`. Answer `y` to stop them (only stopped, nothing deleted; it prints the `docker start …` line that brings them back later), or press Enter to keep them. To stop them without the question:
```bash
python3 check_env.py --yes
```

<details><summary>Hint: check_env.py is not READY</summary>

- `Docker is installed but not running`: start Docker Desktop and wait for *Engine running*.
- `images not pulled yet`: pull again (a Wi-Fi cut stops it; it resumes):
  ```bash
  docker compose pull
  ```
- `GB of memory for Docker`: Docker Desktop → *Settings* → *Resources* → *Memory* → 6 GB → *Apply & restart*.
- `Docker Compose ... (2.24 or newer)`: update Docker Desktop.
</details>

### Step 0.2 · Start Airflow (in class)

Now we start the whole Airflow stack on your laptop and learn which container does what, so that when a task
fails later you know whose logs to read. Your pipelines will be **DAGs** (directed acyclic graphs): a pipeline =
tasks + the order between them, written in a Python file. Airflow keeps track of them in its **metadata
database**, where it stores the DAGs, the runs, the state of each task and the values passed between tasks
(PostgreSQL here); it holds no business data: that goes to the lake.

Start the stack with these three commands:
```bash
docker compose up airflow-init     # creates the database and the user; ends with "exited with code 0"
docker compose up -d               # starts the stack in the background
docker compose ps                  # after about a minute: every service "(healthy)"
```
Open **http://localhost:8080** and log in with **airflow / airflow** (a local account: never expose this stack to
a network).

`compose.yaml` is the **official** Compose file of Airflow 3.4.0; the few lines we changed are marked with
**`# lab:` lines**, listed here:

| Line | Why |
|---|---|
| `name: airflow-lab` | the Compose project name: containers are called `airflow-lab-…`, so this stack never mixes with another lab whose folder is also called `student` |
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

When the stack is up, you should see these four things:
- Every service `Up … (healthy)` (`airflow-init` has exited, that is normal):
  ```bash
  docker compose ps
  ```
- The Airflow UI after the login, with the DAGs found in `dags/` (the five starters, tag `velib-lab`) and **no**
  red *DAG import errors* banner.
- `3.4.0` (the `airflow` command runs in a container):
  ```bash
  docker compose exec airflow-worker airflow version
  ```
- The lake folder exists on your laptop and is mounted in the containers:
  ```bash
  ls datalake
  ```

Notes:
- Stop the stack and **keep** the database, then start it again:
  ```bash
  docker compose down
  docker compose up -d
  ```
  A clean start also deletes the database (`dags/` and `datalake/` stay on your laptop):
  ```bash
  docker compose down -v
  ```
- Something is wrong? Read the logs of `airflow-dag-processor` (your DAG files), `airflow-scheduler` or
  `airflow-worker` (your task code):
  ```bash
  docker compose logs airflow-dag-processor
  ```

### Step 0.3 · Your editor (optional: removes the red underlines)

Airflow keeps running in Docker, but your editor should still understand the Airflow imports, so it completes and
checks your code. It only needs the **Task SDK** (`airflow.sdk`): the small package that holds what a DAG file
imports (`dag`, `task`, `Param`, `Asset`), not the whole of Airflow.

The Task SDK needs Python **3.11 or newer**: check first (macOS stock Python is 3.9: install 3.12 with the second
line, then use `python3.12`).
```bash
python3 --version
brew install python@3.12
```
```bash
python3.12 -m venv .venv
.venv/bin/pip install "apache-airflow-task-sdk==1.4.0" pandas requests
```
Then choose `.venv/bin/python` as the interpreter of this folder (PyCharm: *Add Interpreter → Existing*; VS Code:
*Python: Select Interpreter*) and mark `dags/` as a sources root (PyCharm: right-click → *Mark Directory as →
Sources Root*), like Airflow does in the containers.

You should see that in `dags/ep1_hello_velib.py`, `from airflow.sdk import dag, task` is no longer underlined in red.

### Check Episode 0

```bash
python3 check.py 0
```

You should see `✓ 0.1` (Airflow 3.4.0 answers) to `✓ 0.5` (`./datalake` exists), then
`Episode 0: 100% right · ✓ done, go to Episode 1` once Q0.1 is answered.

**Q0.1** Which component runs the Python code of your tasks? (a) the scheduler (b) the worker (c) the API server
→ *In `my_answers.py`: one letter in quotes, e.g. `Q0_1 = "c"`.*

<details><summary>Hint</summary>

Look at the table of components: one service decides *when*, another one *runs*.
</details>

---

## Episode 1: a first DAG with TaskFlow

Our first DAG, `hello_velib`, has three tasks that pass a value to each other; you will see that value travel
from task to task in the UI and land in the lake. **`@dag`** decorates a Python function: the function name is the
**DAG id**, and calling the function at the end of the file registers the DAG. A function decorated with
**`@task`** is a **task**, and its **name is the task id**.

The value a task **returns** becomes an **XCom** ("cross-communication"): Airflow stores it in the metadata
database and gives it to the task that takes it as an argument. That is also how the order is set, a
**dependency by call**: **calling** a task with the result of another one creates the order, so
`shout(say_hello())` means `say_hello` runs first. No `>>` needed (it still exists, for tasks that exchange no
data: `a >> b`). The third task uses **`@task.bash`**: the function **returns a shell command** (a string),
Airflow runs it, and the last line it prints is the XCom. Each time you start the DAG you get a **run**, one
execution of the whole DAG; the **Grid** of the UI shows one column per run and one row per task.

```python
@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="Europe/Paris"), catchup=False)
def hello_velib():                       # the function name is the DAG id

    @task
    def say_hello() -> str:
        return "hello vélib'"             # a returned value is an XCom

    ...

hello_velib()                            # calling the @dag function registers the DAG
```

Open `dags/ep1_hello_velib.py`: the `@dag` and the imports are written. Fill TODO 1.a to 1.d, one task at a time,
then save.

| TODO | What to write |
|---|---|
| **1.a** | `say_hello()`, a `@task` that returns the string `"hello vélib'"` (return type `-> str`) |
| **1.b** | `shout(message: str)`, a `@task` that prints the message and returns `message.upper()` |
| **1.c** | `write_to_lake(message: str)`, a `@task.bash` that **returns** the command `echo "<message>" > ~/datalake/hello.txt && wc -c < ~/datalake/hello.txt` |
| **1.d** | replace `pass` by the chain of calls, one task inside the other |

Then run it and look at it:
1. Open http://localhost:8080/dags: `hello_velib` appears within 10 s (tag `velib-lab`). Red banner *DAG import
   errors* at the top? Click it: Python tells you the file and the line.
2. Open http://localhost:8080/dags/hello_velib, switch the DAG **on** (toggle), press **Trigger**, then
   **Trigger** again in the form.
3. In the **Grid**, click `shout` in the run: **Logs**, then **XCom**. Click `write_to_lake`: what is its XCom?
4. On your laptop:
   ```bash
   cat datalake/hello.txt
   ```

When it worked, you should see this:
- The Grid: one green column with three rows, `say_hello` → `shout` → `write_to_lake`.
- `shout`: **Logs** shows `received: hello vélib'` (or whatever your `print` says), **XCom** shows `HELLO VÉLIB'`.
- `write_to_lake`: an XCom that is a single number (Q1.3).
- This prints `HELLO VÉLIB'`: a container wrote it, you read it on your laptop, the lake is mounted.
  ```bash
  cat datalake/hello.txt
  ```

```bash
python3 check.py 1        # 1.1 parsed · 1.2 the three tasks · 1.3 @task.bash + chain · 1.4 a green run · 1.5 shout's XCom · 1.6 hello.txt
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
→ *In `my_answers.py`: one letter in quotes, e.g. `Q1_1 = "c"`.*

**Q1.2** What makes `shout` run after `say_hello`?
(a) the order of the functions in the file (b) passing the result of one as the argument of the other
(c) the alphabetical order of the task ids
→ *In `my_answers.py`: one letter in quotes, e.g. `Q1_2 = "c"`.*

**Q1.3** What is the XCom of `write_to_lake`?
→ *A whole number (bytes), digits only, no unit, e.g. `Q1_3 = 57`.*

<details><summary>Hint for Q1.3</summary>

`wc -c` counts **bytes**, not characters. How many bytes does `É` take in UTF-8? Do not forget the newline
`echo` adds.
</details>

---

## Episode 2: params and the date of a run

Every lake folder of the next episodes is named after the day a run is about, so we now write a DAG
`velib_run_info` that takes a **param** (`city`) from the trigger form and tells which day the run is about. A
**Param** is an input of a DAG, given in the trigger form: `params={"city": Param("Paris", type="string")}` in
`@dag(...)` gives the form a `city` field with a default value, checked against its type. One DAG, many inputs.

A task asks Airflow for run information through **context values by name**: it names its arguments,
`def describe_run(params=None, dag_run=None, data_interval_end=None)`, and Airflow fills them. The
**data interval** is the period of data a scheduled run covers (for example 10:00 to 10:05), and
`data_interval_end` is its end. A run started from the trigger form gets the **Logical Date** of the form
(default: now) as its interval. A run started without a logical date (from the REST API or `airflow dags trigger`,
as tools and other DAGs do) has **no data interval**: `None`. **`dag_run.run_after`**, when the run was asked
for, is always set, hence `data_interval_end or dag_run.run_after`. (Clear the Logical Date in the form and the
run has no data interval either.)

**The date that matters is the run's date, never the machine clock.**

In `dags/ep2_velib_run_info.py` the task and its arguments are written; fill TODO 2.a to 2.d:

| TODO | What to write |
|---|---|
| **2.a** | `params={"city": Param("Paris", type="string", description="...")}` in `@dag(...)` |
| **2.b** | `when` = `data_interval_end`, or `dag_run.run_after` when there is none |
| **2.c** | `paris = pendulum.instance(when).in_tz("Europe/Paris")` |
| **2.d** | return the dict `{"city", "run_type", "data_interval_end", "day"}` the comment describes (`day` = `paris.format("YYYYMMDD")`) |

Then on http://localhost:8080/dags/velib_run_info: switch it on, press **Trigger**, set **city** to `Lyon` in the
form, **Trigger**. Open the XCom of `describe_run`.

You should see a trigger form with a **city** field, filled with `Paris`, and then this in the XCom of
`describe_run`: `"city": "Lyon"`, `"run_type": "manual"`, `"day"` = **today's date** in Paris
time (for example `20261212`), and a `data_interval_end`: read it, it is Q2.1.

```bash
python3 check.py 2        # 2.1 param city · 2.2 the task · 2.3 a run with Lyon · 2.4 day = the run's date in Paris time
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
→ *In `my_answers.py`: one letter in quotes, e.g. `Q2_1 = "c"`.*

**Q2.2** Why name the lake folders with the run's date rather than `datetime.now()`?
(a) it is faster (b) a retry, or a re-run of a past day, writes into the same folder again
(c) `datetime.now()` is not allowed in a task
→ *In `my_answers.py`: one letter in quotes, e.g. `Q2_2 = "c"`.*

---

## Episode 3: the raw layer (an API call, retries, mapping)

Now the first layer of the lake, the one every other layer is rebuilt from: a DAG `velib_raw` that stores the two
live Vélib' feeds, untouched, in `raw/velib/<TableName>/<yyyymmdd>/`, and that survives a flaky API.

The source is free, needs **no account and no key**, and is live: the open data of Vélib' Métropole in **GBFS**
(General Bikeshare Feed Specification), the open standard of most bike-sharing systems; `gbfs.json` lists the
feeds. Look at it:
```bash
curl -s https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/gbfs.json | python3 -m json.tool | head -30
curl -s https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status.json | python3 -m json.tool | head -40
```

**`station_status.json`** is the **live** state of every station (bikes and free docks now) and changes every
minute; **`station_information.json`** is the **static** description (name, position, capacity) and almost never
changes. Two change rates, two schemas: two `{TableName}` folders (`StationStatus`, `StationInformation`).

The API is not always kind, so `fetch` gets **retries**: with
`@task(retries=3, retry_delay=pendulum.duration(seconds=20))`, when the task fails (the API answers 503, the
network drops), Airflow waits and runs it again, up to 3 more times. `response.raise_for_status()` turns an HTTP
error into an exception, so the task really fails. One `fetch` per feed comes from **dynamic task mapping**:
`fetch.partial(base_url=VELIB_URL).expand(feed=["station_status",
"station_information"])` creates **one task instance per feed** at run time. `.partial()` = the same value for every instance, `.expand()` =
one instance per value. In the Grid a mapped task is marked `fetch [ ]`. Each instance has a **map index**, its number (0, 1, …),
and a task that receives the results of a mapped task (`summary(results)`) gets **the list** of their XComs.
Keep each one a **small XCom**: a **small dict** (path, size, count); the data itself goes to the lake.

In `dags/ep3_velib_raw.py` the DAG, the tasks `fetch` and `summary` and the folder code are written; fill
TODO 3.a to 3.f:

| TODO | What to write |
|---|---|
| **3.a** | the retries of `fetch`: `@task(retries=3, retry_delay=pendulum.duration(seconds=20))` |
| **3.b** | the GET of `base_url + feed + ".json"` (timeout 30 s), then make an HTTP error fail the task |
| **3.c** | write the bytes **untouched** to `folder / f"{feed}_{when.format('HHmmss')}.json"` |
| **3.d** | return `{"feed", "path", "bytes", "stations"}` (a small dict) |
| **3.e** | `summary` returns `{"files": <number of results>, "stations": {feed: stations, ...}}` |
| **3.f** | one `fetch` per feed with `.partial(...).expand(...)`, then `summary(...)` on the result |

Switch `velib_raw` on, trigger it. In the Grid, click the `fetch [ ]` cell of your run. Then list the files it wrote:
```bash
ls -lh datalake/raw/velib/*/*/
```

When it worked, you should see this:
- The `fetch [ ]` cell opens `fetch [2]`; its **Task Instances [2]** tab lists one instance per feed (map index 0
  and 1), both green, each with its own logs: `station_status: … stations, … bytes -> …`.
- The XCom of `summary`: `"files": 2` and the number of stations of each feed (Q3.1: about the size of the Paris
  network, it changes with the live feed).
- `ls`: one `station_status_<HHMMSS>.json` under `StationStatus/<today>/` and one `station_information_<HHMMSS>.json`
  under `StationInformation/<today>/` (sizes in KB, printed by `ls -lh`).

```bash
python3 check.py 3        # 3.1 tasks · 3.2 mapped + retries · 3.3 two green instances · 3.4 summary · 3.5 raw files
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

Episode 3 needs the live feed. Skip it: this line puts two recorded days in the lake, and
Episodes 4 to 6 work on them. Come back to Episode 3 later.
```bash
python3 stage_replay.py
```
</details>

**Q3.1** How many stations are in your `station_status` file? (the XCom or the log tells you)
→ *A whole number of stations, digits only, e.g. `Q3_1 = 1234`.*

**Q3.2** The API answers *HTTP 503* once. What does `retries=3` do?
(a) the DAG run fails at once (b) the task waits `retry_delay`, runs again, up to 3 more times, and fails only
if every try fails (c) Airflow waits for the API forever
→ *In `my_answers.py`: one letter in quotes, e.g. `Q3_2 = "c"`.*

**Q3.3** In `fetch.partial(base_url=...).expand(feed=[...])`, which argument creates one task instance per
value? (a) `base_url` (b) `feed`
→ *One letter in quotes, e.g. `Q3_3 = "a"`.*

---

## Episode 4: the formatted layer (one mapped task per file, an asset)
> **Same layer, two names:** `formatted` here = `fmt` in the data lake deck (raw → fmt → agg → usage); this lab goes from `formatted` straight to `usage`, so its usage step also does the join.

### Step 4.1 · Put a full recorded day in the lake

To format a whole real day of raw files (one poll every 5 minutes) without waiting 24 hours in front of the live
feed, we use a **replay**: recorded answers of the real feed (16 and 17 November 2026), kept untouched, copied
into your lake as if your Episode 3 DAG had run all day. A few calls were retried (the same poll stored twice) and
one file is truncated, as a broken answer would be.

```bash
python3 stage_replay.py
```

You should see `StationStatus/20261116: 293 files` (and the same for `20261117`).

### Step 4.2 · The DAG `velib_formatted`

This DAG turns **every raw file of a day** into a Parquet file, keeps going when one file is broken, then
announces "the formatted day is ready" with an **asset event** that the next DAG will start from. It maps over a
**list known only at run time**: `list_raw_files()` returns the file names of the day, and
`to_parquet.expand(file_name=list_raw_files())` creates one instance per file: 293 tasks, run 16 at a time
(`max_active_tasks=16`). A DAG file cannot know this number when it is parsed: mapping is decided at run time.
The rule is **reject, do not crash**: `to_parquet` catches the `ValueError` of a broken file and reports it, so a
bad file does not stop the day.

An **asset** is a named piece of data that DAGs produce and consume; `lib/lake.py` declares
`STATUS_FORMATTED = Asset(name="velib_status_formatted", uri=...)`. A task with **`outlets=[STATUS_FORMATTED]`**
has that asset as its **outlet** and emits an **asset event** each time it succeeds;
`outlet_events[STATUS_FORMATTED].extra = {...}` attaches information to that event (here the day and the counts).
Episode 5 starts from this event. The `day` input is a **param with a pattern**: it is checked against `^\d{8}$`
in the trigger form.

In `dags/ep4_velib_formatted.py` the DAG, its `day` param and the three task headers are written; fill
TODO 4.a to 4.e:

| TODO | What to write |
|---|---|
| **4.a** | `list_raw_files` returns the sorted **names** (not paths) of the `*.json` files of the day; no file → raise `FileNotFoundError` |
| **4.b** | `to_parquet` calls `velib.raw_to_formatted(<raw file path>, target)`; on `ValueError` print `REJECTED <file>` and return `rejected: True` |
| **4.c** | `publish` produces the asset: `outlets=[STATUS_FORMATTED]` in its `@task` |
| **4.d** | attach the summary to the event: `outlet_events[STATUS_FORMATTED].extra = summary` |
| **4.e** | the chain: `publish(` `to_parquet` mapped over `list_raw_files()` `)` |

Switch `velib_formatted` on and trigger it (keep `day` = `20261116`). Watch the Grid: click the `to_parquet [ ]`
cell (**Task Instances [N]**); the DAG page also lists the **Created Asset Events**. Open the asset view
http://localhost:8080/assets, then `velib_status_formatted`.

When it worked, you should see this:
- `to_parquet [ ]` runs its instances in about a minute, all green (Q4.1 = their number).
- One instance logs `REJECTED station_status_<HHMMSS>.json: …` (Q4.2) and is still green.
- The XCom of `publish`: `{'day': '20261116', 'files': 292, 'rows': 58400, 'rejected': [...]}`.
- In http://localhost:8080/assets, `velib_status_formatted` has one event, with that dict as its extra.
- `ls datalake/formatted/velib/StationStatus/20261116 | wc -l` → `292`.

```bash
python3 check.py 4        # 4.1 raw files · 4.2 tasks + outlet · 4.3 a green run · 4.4a–d instances, summary, asset event, Parquet files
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

**Q4.1** How many mapped `to_parquet` instances ran for `20261116`?
→ *A whole number of task instances, digits only, e.g. `Q4_1 = 57`.*

**Q4.2** Which file was rejected?
→ *The file name in quotes, with its `.json` extension, without the folder, e.g. `Q4_2 = "station_status_000000.json"`.*

**Q4.3** `to_parquet` returns `{"file", "rows", "rejected"}`, not the DataFrame. Why?
(a) an XCom is stored in the metadata database: keep it small, the data stays in the lake
(b) Airflow forbids pandas in tasks (c) it is faster to compute
→ *In `my_answers.py`: one letter in quotes, e.g. `Q4_3 = "c"`.*

---

## Episode 5: the usage layer, scheduled by an asset

The last DAG, `velib_usage`, **starts by itself** when the formatted day is ready and answers two questions of the
operator: *which stations are empty most often?* and *how full is the network, hour by hour?* This is
**data-aware scheduling**: with **`schedule=[STATUS_FORMATTED]`** there is no clock, and the DAG runs after each
asset event of `velib_status_formatted`. Several assets: `schedule=(asset_a & asset_b)` waits for both, `|` for
either. `velib_formatted` is the **producer** of the asset and `velib_usage` its **consumer**; the usage tasks also
have `outlets=[VELIB_USAGE]`, so the next consumer (a dashboard, an export) could start from them.

The consumer needs no param: **`triggering_asset_events`** holds the events that started this run, with their
`extra`, and `pick_day` reads the day the producer wrote. After it, the two usage tasks take the same input and do
not depend on each other, so as **parallel tasks** they **run in parallel**.

In `dags/ep5_velib_usage.py` the DAG and the task `most_often_empty` are written; fill TODO 5.a to 5.d:

| TODO | What to write |
|---|---|
| **5.a** | `schedule=[STATUS_FORMATTED]` instead of `schedule=None` |
| **5.b** | `pick_day`: read `triggering_asset_events[STATUS_FORMATTED]`, print them, return the `day` of the last one |
| **5.c** | `occupancy_by_hour(day)`, built like `most_often_empty`: `velib.occupancy_by_hour(polls)`, written to `usage_folder("OccupancyByHour", day)` |
| **5.d** | the chain: `day = pick_day()`, then both usage tasks take `day` |

Then:
1. Switch `velib_usage` **on** (http://localhost:8080/dags/velib_usage). It does not run yet: no new event.
2. Trigger `velib_formatted` again (day `20261116`). When `publish` turns green, `velib_usage` starts by itself.
3. Read the logs of `most_often_empty` and `occupancy_by_hour`; the tables are also in
   `datalake/usage/velibAnalysis/`.

When it worked, you should see this:
- A new run of `velib_usage` whose run type is **asset triggered**, with `most_often_empty` and
  `occupancy_by_hour` side by side after `pick_day`.
- `pick_day` logs `started by 1 event(s): [{'day': '20261116', …}]`.
- `most_often_empty` logs a table of 10 stations (`station_id`, `polls`, `empty_polls`, `empty_pct`), the top one
  first (Q5.2); `occupancy_by_hour` logs **24** rows, hours 0 to 23 in Paris time (Q5.3).
- http://localhost:8080/assets shows the producer and the consumer of `velib_status_formatted`.
- One `part-0.snappy.parquet` per table:
  ```bash
  ls datalake/usage/velibAnalysis/*/20261116/
  ```

```bash
python3 check.py 5        # 5.1 asset schedule, DAG on · 5.2 tasks · 5.3a–d asset-triggered run, both tables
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

This catch-up formats the day for you (one marked file, not counted as your work) and posts an asset
event through the REST API: `velib_usage` starts if it is switched on and its `schedule` is written.
```bash
python3 catchup.py 5
```
</details>

**Q5.1** What starts `velib_usage`? (a) a cron schedule (b) the asset event emitted by `publish` of
`velib_formatted` (c) you, with Trigger
→ *In `my_answers.py`: one letter in quotes, e.g. `Q5_1 = "c"`.*

**Q5.2** On 20261116, what share of its polls was the top station empty? (`empty_pct`)
→ *A percentage with one decimal, dot as separator, no `%` sign, e.g. `Q5_2 = 12.3`.*

**Q5.3** On 20261116, at which hour (Paris time) are the most stations empty?
→ *The hour as a whole number from 0 to 23, e.g. `Q5_3 = 14` for 14:00–14:59.*

---

## ★ Episode 6: go further

No new file: you change and re-run the DAGs you wrote.

### Step 6.1 · Run it again, safely

You will often re-run a day, so we prove that a retry or a re-run leaves the lake as it was. A task that does this
is **idempotent** (safe to re-run): running it twice leaves the same result as running it once. Here each output
file has a **fixed name** derived from its input, so a second run **overwrites** the same files. To run a run or a
task again from the UI, you **Clear** it in the Grid.

Trigger `velib_formatted` once more for `20261116` (or, in the Grid, select the run → **Clear**). Count the
files: `ls datalake/formatted/velib/StationStatus/20261116 | wc -l`.

You should see still **292** files after the third run: nothing was duplicated.

### Step 6.2 · A second day, with no code change

The same pipeline runs on another day just by changing the param, and the consumer follows. Trigger
`velib_formatted` with `day` = `20261117` in the form.

You should see in `publish`: `'day': '20261117', 'files': 278, 'rows': 55600`; then `velib_usage` runs by itself
(asset triggered) for `20261117` (the event carries the day): its top station is Q6.2.

### Step 6.3 · A schedule

Now the raw DAG becomes a collector that builds a time series by itself, with a **cron schedule**:
`schedule="*/5 * * * *"` = every 5 minutes. With `catchup=False` Airflow does not create the runs of the past
since `start_date`.

In `dags/ep3_velib_raw.py` set `schedule="*/5 * * * *"`, keep the DAG on, and let it run while you work.

You should see in the Grid of `velib_raw` a new **scheduled** run every 5 minutes; after 10 minutes, two
more `station_status_<HHMMSS>.json` files in today's raw folder: a **time series** of polls, the material of the
usage layer.

### Step 6.4 · Test without the UI (not checked)

While you write a DAG, you can check and run it from the terminal:
```bash
docker compose exec airflow-worker airflow dags list-import-errors     # empty = every file parses
docker compose exec airflow-worker airflow dags test hello_velib       # runs the whole DAG in one process
```

You should see that `list-import-errors` prints no error, and `dags test` prints the logs of the three tasks as they
run. It is a real run: it shows in the Grid and gets a logical date (= the moment of the test), like a run
from the trigger form; a run started without one (REST API, `airflow dags trigger`) has none. On `velib_formatted` it emits the asset event, so `velib_usage` starts too.

```bash
python3 check.py 6        # 6.1 re-run, still 292 · 6.2 second day · 6.3 usage for 20261117 · 6.4 two scheduled runs
```

**Q6.1** Your task writes the day's table. Which write is safe to retry? (a) **append** to the folder
(b) **overwrite** the day's files (same names)
→ *One letter in quotes, e.g. `Q6_1 = "a"`.*

<details><summary>Hint for Q6.1</summary>

Imagine the task succeeds, then you *Clear* it: what does the folder contain after the second run, in each
case?
</details>

**Q6.2** Which `station_id` is empty most often on 20261117?
→ *The station_id, digits only, e.g. `Q6_2 = 12345678`.*

---

## When you are done
- Your overall progress (keep `dags/` and `my_answers.py`: they are your work):
  ```bash
  python3 check.py
  ```
- Stop the stack (the database and the lake stay):
  ```bash
  docker compose down
  ```
  Or also delete the database (delete `datalake/` by hand if you need the space):
  ```bash
  docker compose down -v
  ```
- In the project, your DAGs follow the same pattern: raw → formatted → usage, one asset per layer, retries on
  every call to the outside world, small XComs, outputs safe to re-run.
