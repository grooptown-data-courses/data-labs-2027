## Episode II–III on Airflow 3.4 (Docker Compose)

You run the **official Docker Compose stack** of Airflow 3.4.0: the same components as a real deployment (API server, scheduler, DAG processor, triggerer, Celery worker, PostgreSQL 19, Redis), on your laptop. Every command and every DAG of this part works on Airflow 3.4. The screenshots below show the ideas (toggle, trigger, grid, logs); your screen may place them slightly differently.

### 1. Before the lab: Docker and the images
- Install **Docker Desktop** (Mac, Windows) or **Docker Engine** with the Compose plugin (Linux). On Windows, Docker Desktop uses **WSL 2**: open an Ubuntu terminal and work in your Linux home folder (`~`), **not** in `/mnt/c/...` (files there are slow and the permissions break).
- Give Docker **at least 5 GB of memory** (Docker Desktop → *Settings* → *Resources*). Airflow alone needs 4 GB (8 GB recommended by the Airflow documentation); the Elasticsearch lab of the course needs more.
- Pull the three images **at home**, before the lab (about 3 GB; the room Wi-Fi cannot do it for the whole class):
```bash
docker pull apache/airflow:3.4.0-python3.12
docker pull postgres:19
docker pull redis:7.2-bookworm
```

### 2. Create the project folder
One folder holds everything: the Compose file, your DAGs, the logs and the data lake.
```bash
mkdir airflow-project && cd airflow-project
curl -LfO 'https://airflow.apache.org/docs/apache-airflow/3.4.0/docker-compose.yaml'
sed -i.bak -e 's#postgres:16#postgres:19#' \
       -e 's#postgresql/data#postgresql#' docker-compose.yaml
mkdir -p ./dags ./logs ./plugins ./config ./datalake
echo "AIRFLOW_UID=$(id -u)" > .env
echo "AIRFLOW_IMAGE_NAME=apache/airflow:3.4.0-python3.12" >> .env
echo "AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL=10" >> .env
```
- `sed`: the metadata database runs on **PostgreSQL 19**, the latest release (the image you pulled). PostgreSQL 18 and later images keep their data under `/var/lib/postgresql`, so the second expression moves the volume there; without it the database container does not start. `docker-compose.yaml.bak` is the untouched file (you can delete it).
- `AIRFLOW_UID`: the containers write into your folders with your own user id (on Linux, otherwise the files belong to `root`).
- `AIRFLOW_IMAGE_NAME`: the image you pulled. Without this line the Compose file asks for `apache/airflow:3.4.0`, a **different** image (Python 3.13), and Docker downloads it too.
- `AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL=10`: Airflow looks for **new** DAG files every 10 s instead of every 5 minutes. Any setting of `airflow.cfg` can be given this way: `AIRFLOW__{SECTION}__{KEY}`.

**Mount the data lake.** The tasks run inside the containers, where your home folder is `/home/airflow`: the lab code writes into `~/datalake`, that is `/home/airflow/datalake`. To see the files on your laptop and keep them when the containers are deleted, open `docker-compose.yaml`, find the `volumes:` list of `x-airflow-common` (near the top, four lines) and add a fifth line:
```yaml
  volumes:
    - ${AIRFLOW_PROJ_DIR:-.}/dags:/opt/airflow/dags
    - ${AIRFLOW_PROJ_DIR:-.}/logs:/opt/airflow/logs
    - ${AIRFLOW_PROJ_DIR:-.}/config:/opt/airflow/config
    - ${AIRFLOW_PROJ_DIR:-.}/plugins:/opt/airflow/plugins
    - ./datalake:/home/airflow/datalake
```
Indent it exactly like the four lines above it (YAML is strict about spaces).

### 3. Launch Airflow
```bash
docker compose up airflow-init
docker compose up -d
docker compose ps
```
The first command creates the metadata database and the user, and ends with `airflow-init-1 exited with code 0` (the lines `The "FERNET_KEY" variable is not set` printed by every `docker compose` command are expected here: that key encrypts stored passwords, and this local stack stores none). The second starts the stack in the background. After about a minute, `docker compose ps` shows every service `(healthy)`. Open http://localhost:8080 and log in with **airflow / airflow** (a local test account: never expose this stack to a network).

Notes:
- **Not for production**: the passwords are the defaults, and everything runs on one machine. In production the same components run on separate machines, with a managed PostgreSQL.
- **Stop and restart**: `docker compose down` stops the stack and **keeps** the database (your runs and their history); `docker compose up -d` starts it again. `docker compose down -v` also deletes the database (a clean start). Your DAGs, logs and lake stay in the project folder in both cases.
- **Something is wrong?** `docker compose logs airflow-scheduler` (or `airflow-dag-processor`, `airflow-worker`). Port 8080 already used: change `"8080:8080"` into `"8081:8080"` in `docker-compose.yaml` and open http://localhost:8081.
- **The `airflow` command** runs inside a container: `docker compose run --rm airflow-cli airflow version` prints `3.4.0`.

### 4. Try the example DAGs and discover the UI
The stack loads the example DAGs. Open the DAG list, search `example_bash_operator`, switch it on with its toggle, then press **Trigger**. Open the run: the **Grid** shows one column per run and one row per task, the **Graph** shows the dependencies, and a click on a task instance shows its **Logs**. Trigger it several times and watch the states (queued, running, success, skipped). The code is in the **Code** tab.

### 5. Your project and your first DAG
Your DAG files go in `airflow-project/dags/` (inside the containers: `/opt/airflow/dags`). Open the folder `airflow-project` as a project in PyCharm (or VS Code).

**Remove the red underlines.** Airflow runs in Docker, but your editor needs the Airflow package to understand the imports. Create a virtual environment in the project folder and install Airflow 3.4.0 into it, for the editor and for the tests (Python **3.11 to 3.14**, Airflow 3.4.0 refuses older ones: check with `python3 --version`. On macOS the stock `python3` is 3.9: install a newer Python with Homebrew (`brew install python@3.12`) or python.org and create the venv with `python3.12 -m venv .venv`; the containers use 3.12):
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install "apache-airflow==3.4.0" --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-$(python3 -c 'import sys; print(f"{sys.version_info[0]}.{sys.version_info[1]}")').txt"
```
Then choose `.venv/bin/python` as the interpreter of the project (PyCharm: bottom-right corner → *Add Interpreter* → *Existing environment*). On Windows, run these commands in the WSL terminal and choose the **WSL** interpreter in PyCharm.

Create `dags/my_first_dag.py`:
```python
from datetime import datetime, timedelta

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

with DAG(
        "my_first_dag",
        default_args={
            "depends_on_past": False,
            "retries": 1,
            "retry_delay": timedelta(minutes=5),
        },
        description="A first DAG",
        schedule=None,
        start_date=datetime(2026, 1, 1),
        catchup=False,
        tags=["example"],
) as dag:
    dag.doc_md = """
        This is my first DAG in Airflow.
        I can write documentation in Markdown here with **bold text** or __bold text__.
    """

    def task1():
        print("Hello Airflow - This is Task 1")

    def task2():
        print("Hello Airflow - This is Task 2")

    t1 = PythonOperator(
        task_id="task1",
        python_callable=task1,
    )

    t2 = PythonOperator(
        task_id="task2",
        python_callable=task2,
    )

    t1 >> t2
```
Three things to notice: the schedule is given with `schedule=` (`schedule_interval=`, seen in many tutorials, raises a `TypeError` on Airflow 3.4); `DAG` comes from `airflow.sdk`, the public interface for DAG authors; `PythonOperator` comes from the *standard* provider. There are no e-mail settings: e-mail alerts need an SMTP server, which this stack does not have.

The DAG appears in the list within about 10 s (tag `example`, switched off). If it does not, look at the top of the DAG list for an **import error**, or run `docker compose logs airflow-dag-processor`. Switch it on, press **Trigger**, open the run, click `task1`, then **Logs**: you find `Hello Airflow - This is Task 1`. You have run your first DAG.

### 6. Parametrize tasks
One function, reused by several tasks with different parameters:
```python
    def launch_task(**kwargs):
        print("Hello Airflow - This is Task with param1:", kwargs["param1"],
              " and param2: ", kwargs["param2"])

    t1 = PythonOperator(
        task_id="task1",
        python_callable=launch_task,
        op_kwargs={"param1": "Task 1", "param2": "value1"},
    )

    t2 = PythonOperator(
        task_id="task2",
        python_callable=launch_task,
        op_kwargs={"param1": "Task 2", "param2": "value2"},
    )

    # t1 >> t2 can also be written like this:
    t1.set_downstream(t2)
```
Airflow always passes the context (the run, its dates, its configuration) to a function that accepts `**kwargs`: there is nothing to switch on (`provide_context=True`, seen in many tutorials, is refused by Airflow 3.4).

### 7. Generate tasks dynamically
Add `params={"fake_param_to_have_conf_in_ui": 123}` to the arguments of `DAG(...)` (it gives the trigger form a field, used in §8) and replace the tasks by a loop:
```python
    def launch_task(**kwargs):
        print("Hello Airflow - This is Task with task_number:", kwargs["task_number"])

    tasks = []
    for i in range(6):
        task = PythonOperator(
            task_id="task" + str(i),
            python_callable=launch_task,
            op_kwargs={"task_number": "task" + str(i)},
        )
        tasks.append(task)
        if i > 0:
            tasks[i - 1].set_downstream(tasks[i])
```
Read the code, look at the **Graph**, trigger it, read the logs. Because a DAG is Python, tasks (and even DAGs) can be generated by code.

### 8. Run a DAG with a configuration
Print what Airflow passes to the function:
```python
    def launch_task(**kwargs):
        print("Hello Airflow - This is Task with task_number:", kwargs["task_number"])
        print("kwargs['params']", kwargs["params"])
        print("kwargs['dag_run']", kwargs["dag_run"])
        print("kwargs['dag_run'].conf", kwargs["dag_run"].conf)
```
Trigger the DAG **with a configuration**: in the trigger form, give this JSON as the run configuration; or from a terminal:
```bash
docker compose run --rm airflow-cli airflow dags trigger my_first_dag --conf '{"ParamFromConf": 1234, "SecondParamFromConf": "Hello from Conf"}'
```
In the logs, `kwargs['dag_run'].conf` is `{'ParamFromConf': 1234, 'SecondParamFromConf': 'Hello from Conf'}`, and `kwargs['params']` holds the params of the DAG **plus** the configuration: `{'fake_param_to_have_conf_in_ui': 123, 'ParamFromConf': 1234, 'SecondParamFromConf': 'Hello from Conf'}` (a key given in the configuration replaces the param of the same name). Which line of code reads the configuration? A configuration makes **one generic DAG** run with different inputs.

### 9. The date of the run (never the machine clock)
A DAG usually runs on a schedule (every day, every 5 minutes) and can be **re-run** later for a past day: the date that matters is the one of the **run**, not the time on the machine.
```python
    def launch_task(**kwargs):
        print("Hello Airflow - This is Task with task_number:", kwargs["task_number"])
        # WRONG: the clock of the machine, different at every retry or re-run
        # from datetime import date; today = date.today()
        # GOOD: the dates of the run
        print("logical_date", kwargs.get("logical_date"))
        print("data_interval_end", kwargs.get("data_interval_end"))
        print("run_after", kwargs["dag_run"].run_after)
```
Trigger the DAG and read the log: for a run started by hand, `logical_date` and `data_interval_end` are **`None`** (a manual run has no schedule interval): the keys are even **missing** from `kwargs`, so `kwargs["logical_date"]` fails with `KeyError` and you need `kwargs.get(...)`. `run_after` is always set. So write `t = kwargs.get("data_interval_end") or kwargs["dag_run"].run_after` when you need a date. `ds` and `ts` are missing too on a manual run, and there is no `execution_date` in Airflow 3.4 (use `logical_date`). References: https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dag-run.html and https://airflow.apache.org/docs/apache-airflow/stable/templates-ref.html

### 10. Join tasks (one task waits for several)
```python
    tasks = []
    TASKS_COUNT = 6
    for i in range(TASKS_COUNT):
        task = PythonOperator(
            task_id="task" + str(i),
            python_callable=launch_task,
            op_kwargs={"task_number": "task" + str(i)},
        )
        tasks.append(task)

    # In Python [-1] gets the last element of a list
    last_task = tasks[-1]

    for i in range(TASKS_COUNT - 1):
        tasks[i].set_downstream(last_task)
```
In the **Graph**, `task0` to `task4` all point to `task5`, which waits for the five of them.

### 11. Call Python code from another file (testability)
Long code inside the DAG file is hard to test (you would have to trigger the DAG every time). Put it in a normal Python file:
- in `dags/`, create the folder `lib/` and the file `lib/data_fetcher.py`:
```python
def fetch_data(**kwargs):
    print("We will get data from Vélib' here ...")
    print(" ...")
    print("Done !")
```
- in `my_first_dag.py`, import it and call it from a task (Airflow puts the `dags/` folder on the Python path, so the import starts at `lib`):
```python
from lib.data_fetcher import fetch_data

    fetch_task = PythonOperator(
        task_id="fetch_data",
        python_callable=fetch_data,
    )
```
(the import goes at the top of the file, the task inside the `with DAG(...)` block). Trigger the DAG to test it. If PyCharm underlines `lib` in red: right-click `dags/` → *Mark Directory as* → *Sources Root* (Airflow does the same thing for you inside the containers).
- **Test it outside Airflow**: create the folder `test/` at the root of the project, **not** inside `dags/` (the DAG processor would import it every few seconds), with `test/test_data_fetcher.py`:
```python
from dags.lib.data_fetcher import fetch_data

fetch_data()
```
Run it from PyCharm (right-click → *Run*) or from the project folder with `PYTHONPATH=. python test/test_data_fetcher.py` (not `python -m test....`: `test` is also the name of a package of the Python standard library). It prints the three lines without Airflow. Set a breakpoint and run it in debug mode to inspect the variables.

**Where do the files go?** A task that runs in Airflow writes its lake into `airflow-project/datalake/` (the mount of §2). A test that runs on your laptop writes into `~/datalake` of your laptop. To have one lake only, link them once (Mac, Linux, WSL; only if `~/datalake` does not exist yet): `ln -s "$PWD/datalake" ~/datalake`.

## Episode V — Extract from the Vélib' feed (GBFS)

The source of this episode is free, needs **no account and no key**, and is **live**: the open data of **Vélib' Métropole**, the Paris bike-sharing system. It is published in **GBFS** (General Bikeshare Feed Specification), the standard used by almost every bike-sharing operator in the world. You learn how to call a web API from a task and store the answer untouched in the `raw` layer.

### 1. Discover the feed
GBFS is a set of small JSON files, all listed in a discovery file. Look at it, then at the two feeds we will use:
```bash
curl -s https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/gbfs.json | python3 -m json.tool | head -40
curl -s https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status.json | python3 -m json.tool | head -50
```
`station_status.json` looks like this (shortened to the first station):
```json
{
  "lastUpdatedOther": 1795466778,
  "ttl": 3600,
  "data": {
    "stations": [
      {
        "station_id": 213688169,
        "num_bikes_available": 8,
        "numBikesAvailable": 8,
        "num_bikes_available_types": [{"mechanical": 5}, {"ebike": 3}],
        "num_docks_available": 27,
        "numDocksAvailable": 27,
        "is_installed": 1,
        "is_returning": 1,
        "is_renting": 1,
        "last_reported": 1795465660,
        "stationCode": "16107",
        "station_opening_hours": null
      }
    ]
  }
}
```
The two feeds of the project:
- **`station_status.json`**: the **live** state of every station (bikes and free docks right now). It changes every minute or two.
- **`station_information.json`**: the **static** description of every station (name, latitude, longitude, capacity). It almost never changes.

**Questions** (answer them before writing any code):
1. How many stations are in `station_status.json`? (Hint: `python3 -c` with `json.load` and `len`, or `jq '.data.stations | length'`.)
2. Which fields appear twice in each station, once in `snake_case` and once in `camelCase`? Which spelling does the GBFS standard use?
3. Call the same URL twice, one minute apart, and compare `lastUpdatedOther`. Is the feed really refreshed only every `ttl` seconds?
4. Why are the status and the information in **two different files**? What does it tell you about the "golden rule" of Episode IV?

### 2. Call the API from Python
```bash
pip3 install requests
```
Replace the content of `lib/data_fetcher.py` with:
```python
import os
from datetime import datetime

import requests

HOME = os.path.expanduser('~')
DATALAKE_ROOT_FOLDER = HOME + "/datalake/"
VELIB_URL = "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/"


def fetch_data_from_velib(feed="station_status", data_entity_name="StationStatus", **kwargs):
    print("We are getting data from Vélib' ...", feed)
    now = datetime.now()
    current_day = now.strftime("%Y%m%d")
    TARGET_PATH = DATALAKE_ROOT_FOLDER + "raw/velib/" + data_entity_name + "/" + current_day + "/"
    os.makedirs(TARGET_PATH, exist_ok=True)

    response = requests.get(VELIB_URL + feed + ".json", timeout=30)
    response.raise_for_status()

    # raw layer = the data untouched, as the source sent it
    file_name = feed + "_" + now.strftime("%H%M%S") + ".json"
    with open(TARGET_PATH + file_name, "wb") as f:
        f.write(response.content)
    print("Done !", TARGET_PATH + file_name)
    return file_name
```
Update `test/test_data_fetcher.py` (it still imports the function we just renamed):
```python
from dags.lib.data_fetcher import fetch_data_from_velib

fetch_data_from_velib()
```
Run `test_data_fetcher`, then check that a new file appears in the lake:
```bash
ls -lh ~/datalake/raw/velib/StationStatus/*/
```
You get one `station_status_HHMMSS.json` file of about 0.5 MB (the time of the call is in the file name). "You have loaded data from Vélib'."

Why is it fine to have **several files in the same `{date}` folder**? Because they all have the same schema: the golden rule is respected, and each new call adds one more snapshot of the whole network. Run the test three times and look at the folder.

**Your turn**
1. Fetch `station_information` too: call the function with `feed="station_information"` and `data_entity_name="StationInformation"`. In the DAG of Episode IV this becomes a second task (the arguments go in `op_kwargs`, as in Episode III).
2. **Robustness.** What happens to the DAG if the API answers with an error or does not answer? Which line of the function makes the task fail, and which Airflow settings (Episode III) make it try again?
3. **Time series.** Schedule the DAG every 5 minutes (a cron expression, `*/5 * * * *`) and let it run for an hour. What can you do with the data that you could not do with a single snapshot?

**Airflow 3.4 notes**
- **The date of a manual run.** If your DAG uses the date of the run (for example to name a folder), a run started with the *Trigger* button has **no data interval**: `logical_date` and `data_interval_end` are `None`, and formatting them crashes the task. Ask Airflow for both arguments and take the first one that exists: `def my_task(data_interval_end=None, dag_run=None):` then `t = data_interval_end or dag_run.run_after`. (The functions of this episode use the machine clock, `datetime.now()`, so they are not affected.)
- **Testing your DAGs.** `DagBag(include_examples=False)`, seen in many tutorials, raises a `TypeError` on Airflow 3.4. Use `from airflow.dag_processing.dagbag import DagBag` and `DagBag(dag_folder="<your dags folder>")`, then `assert dagbag.import_errors == {}`.

### 3. Other cities
GBFS is a standard: the same code works for most bike-sharing and scooter operators in the world. The community catalogue is https://github.com/MobilityData/gbfs/blob/master/systems.csv (column "Auto-Discovery URL" = the `gbfs.json` of each system). For your project you can keep Paris, or use it as a template for another city.

## Episode VII §2 — Vélib' → formatted

Inspect the raw file you stored in Episode V:
```bash
head -c 800 ~/datalake/raw/velib/StationStatus/<date>/station_status_<time>.json
```
It is **one JSON object**, not one record per line: the stations are in the list `data.stations`. We want **one row per station**. Three things to clean:
- `num_bikes_available_types` is a list of one-key objects (`[{"mechanical": 5}, {"ebike": 3}]`): we turn it into two columns, `mechanical` and `ebike`;
- `numBikesAvailable` and `numDocksAvailable` are copies of the standard fields: we drop them;
- `station_opening_hours` is always empty: we drop it. The timestamps are Unix epochs in seconds: we convert them to real timestamps, in **UTC** (an epoch is an instant; Paris time is only a way to display it).

`lib/raw_to_fmt_velib.py`:
```python
import json
import os

import pandas as pd

HOME = os.path.expanduser('~')
DATALAKE_ROOT_FOLDER = HOME + "/datalake/"


def convert_raw_to_formatted(file_name, current_day):
    STATUS_PATH = DATALAKE_ROOT_FOLDER + "raw/velib/StationStatus/" + current_day + "/" + file_name
    FORMATTED_STATUS_FOLDER = DATALAKE_ROOT_FOLDER + "formatted/velib/StationStatus/" + current_day + "/"
    os.makedirs(FORMATTED_STATUS_FOLDER, exist_ok=True)

    with open(STATUS_PATH) as f:
        payload = json.load(f)
    df = pd.DataFrame(payload["data"]["stations"])

    # [{"mechanical": 5}, {"ebike": 3}]  ->  two columns
    bikes_by_type = df["num_bikes_available_types"].apply(lambda types: {k: v for t in types for k, v in t.items()})
    df["mechanical"] = bikes_by_type.apply(lambda d: d.get("mechanical", 0))
    df["ebike"] = bikes_by_type.apply(lambda d: d.get("ebike", 0))

    df["last_reported"] = pd.to_datetime(df["last_reported"], unit="s", utc=True)
    df["fetched_at"] = pd.to_datetime(payload["lastUpdatedOther"], unit="s", utc=True)
    # errors="ignore": if the operator stops sending the camelCase copies one day, the task must not fail
    df = df.drop(columns=["num_bikes_available_types", "numBikesAvailable", "numDocksAvailable",
                          "station_opening_hours"], errors="ignore")

    parquet_file_name = file_name.replace(".json", ".snappy.parquet")
    # coerce_timestamps="us": pandas keeps nanoseconds, which Spark cannot read (Episode VIII); microseconds it can
    df.to_parquet(FORMATTED_STATUS_FOLDER + parquet_file_name, coerce_timestamps="us")
```
Test it like the IMDB one (`test/test_raw_to_fmt_velib.py`), with the name of your raw file and today's date:
```python
from dags.lib.raw_to_fmt_velib import convert_raw_to_formatted

convert_raw_to_formatted("station_status_142501.json", "20270205")
```
Then check the result:
```python
import pandas as pd

df = pd.read_parquet("<path of the .snappy.parquet file>")
print(df.dtypes)
print(df.head())
print(len(df), "stations")
```
**Questions**
1. Compare the size of the raw JSON file and of the Parquet file. Which one is bigger? Which one is faster to read for a query that only needs `num_bikes_available`, and why?
2. The first line of the code reads the **whole** JSON file into memory. Is that a problem for this file? For a feed 1000 times bigger?
3. Which column will let you **join** this table with `StationInformation` later, and is it already in the Parquet file?

**Your turn**: write `lib/raw_to_fmt_velib_information.py` for `StationInformation` (same pattern, different entity folder, different columns).

## Episode VIII §3 — Vélib' → usage with Spark SQL

The IMDB example above turns ratings into statistics. The Vélib' branch of the DAG needs its own `usage` step, otherwise it stores data that nobody uses. The operator asks two questions:
- **Which stations are empty most often?** (a customer arrives and finds no bike)
- **How full is the network, hour by hour?** (when do the rush hours empty the stations?)

You need a day of snapshots in `formatted/velib/StationStatus/<date>/`: let the DAG run every 5 minutes (Episode V, *Your turn 3*), or ask your teacher for the replay dataset of the course (two days of polls, one file every 5 minutes, already in the same format as the feed).

Install PySpark (it brings Spark with it; Spark 4 needs **Java 17 or 21**, check with `java -version`):
```bash
pip3 install pyspark
```
If Airflow runs in the official Airflow 3 Docker image (Debian 13), Java 17 is not packaged there: install `openjdk-21-jre-headless` (`apt-get install -y openjdk-21-jre-headless` in your Dockerfile, as `root`).

In the Airflow task log, the first lines Spark prints (`Using Spark's default log4j profile`, `Setting default log level to "WARN"`, `WARN NativeCodeLoader`, the `[Stage 0:>` progress bar) are shown at level **error**: Airflow marks everything written to stderr that way. They are not failures; what counts is the task state (green = success). With pandas 3 you also get `FutureWarning: PySpark does not yet fully support pandas >= 3.0.0`: harmless here, because this code never converts between Spark and pandas (no `toPandas()`, no pandas UDF).
`lib/combine_velib.py`:
```python
import os

from pyspark.sql import SparkSession

HOME = os.path.expanduser('~')
DATALAKE_ROOT_FOLDER = HOME + "/datalake/"


def combine_velib(current_day):
    STATUS_FOLDER = DATALAKE_ROOT_FOLDER + "formatted/velib/StationStatus/" + current_day + "/"
    USAGE_EMPTY_FOLDER = DATALAKE_ROOT_FOLDER + "usage/velibAnalysis/StationsMostOftenEmpty/" + current_day + "/"
    USAGE_HOURLY_FOLDER = DATALAKE_ROOT_FOLDER + "usage/velibAnalysis/OccupancyByHour/" + current_day + "/"

    spark = (SparkSession.builder.appName("CombineVelib")
             .config("spark.sql.session.timeZone", "Europe/Paris")   # Paris stations: show hours in Paris time
             .getOrCreate())
    spark.read.parquet(STATUS_FOLDER).createOrReplaceTempView("station_status")

    # One row per station and per poll. A retried API call can store the same poll twice: DISTINCT removes it.
    # Negative counts are impossible values sent by the source: we leave them out.
    spark.sql("""
        CREATE OR REPLACE TEMP VIEW station_poll AS
        SELECT DISTINCT station_id, fetched_at, num_bikes_available, num_docks_available, is_renting
        FROM station_status
        WHERE num_bikes_available >= 0 AND num_docks_available >= 0
    """)

    # Question 1: share of the polls where the station had no bike (closed stations are not counted)
    most_often_empty_df = spark.sql("""
        SELECT station_id,
               COUNT(*) AS polls,
               SUM(CASE WHEN num_bikes_available = 0 THEN 1 ELSE 0 END) AS empty_polls,
               ROUND(100 * AVG(CASE WHEN num_bikes_available = 0 THEN 1 ELSE 0 END), 1) AS empty_pct
        FROM station_poll
        WHERE is_renting = 1
        GROUP BY station_id
        ORDER BY empty_pct DESC, station_id
        LIMIT 10
    """)
    most_often_empty_df.show()
    most_often_empty_df.write.mode("overwrite").parquet(USAGE_EMPTY_FOLDER)

    # Question 2: for each hour of the day, how full are the stations and how many are empty?
    occupancy_by_hour_df = spark.sql("""
        SELECT HOUR(fetched_at) AS hour,
               COUNT(DISTINCT fetched_at) AS polls,
               ROUND(100 * AVG(num_bikes_available / NULLIF(num_bikes_available + num_docks_available, 0)), 1)
                   AS occupancy_pct,
               ROUND(100 * AVG(CASE WHEN num_bikes_available = 0 THEN 1 ELSE 0 END), 1) AS empty_pct
        FROM station_poll
        WHERE is_renting = 1
        GROUP BY HOUR(fetched_at)
        ORDER BY hour
    """)
    occupancy_by_hour_df.show(24)
    occupancy_by_hour_df.write.mode("overwrite").parquet(USAGE_HOURLY_FOLDER)
```
Test it like the others (`test/test_combine_velib.py`), with a day for which you have formatted files:
```python
from dags.lib.combine_velib import combine_velib

combine_velib("20261116")
```
In the DAG, `combine_velib` is the `produce_usage` task of the Vélib' branch: it runs after `raw_to_formatted` (`fetch >> format >> combine`).

If you did the PySpark lab, it is the same data with other names: `formatted` here = `fmt` there, `usage` here ≈ `agg` there, the table `StationStatus` here = `station_status` there. Both conventions are common; what matters is to pick one per lake and keep it.

**Questions**
1. Why the `DISTINCT` in `station_poll`? Remove it and compare the `polls` column of the first table: what does the difference tell you about the raw layer?
2. `occupancy_pct` divides by `num_bikes_available + num_docks_available`, not by the capacity of the station. Why are they not always equal? Where is the capacity?
3. Replace `"Europe/Paris"` with `"UTC"` in the session configuration and run again. What changes in `occupancy_by_hour`, and why? (Hint: in which time zone is `fetched_at` stored? And what would happen with no setting at all, on a laptop in Paris and on a cloud machine?)
4. The IMDB `combine_data.py` above uses `SQLContext` and `registerTempTable`. What replaces them here?

**Your turn**
1. Join `StationsMostOftenEmpty` with your formatted `StationInformation` (Episode VII, *Your turn*) to show the **name** and the **capacity** of the 10 stations, and leave out the rows where the number of bikes exceeds the capacity.
2. Add a third usage: for each station, the hour of the day when it is most often empty. Which SQL feature gives "the best row per group"?
3. **Run it twice.** Airflow retries a failed task, and you will often *Clear* a task to run it again. Run `raw_to_formatted` and `combine_velib` twice for the same day and count the files and rows in `formatted/velib/StationStatus/<date>/` and in both `usage` folders after each run. Do the numbers change? Now replace `mode("overwrite")` by `mode("append")` in `combine_velib`, run it twice, and count again. Which write is safe to retry, and why?
