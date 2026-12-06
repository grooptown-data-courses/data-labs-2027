# Lakehouse lab 2027 (student package)

A lakehouse on your laptop: Apache Iceberg tables on an S3-compatible object store, with Spark, PyIceberg and DuckDB.
Everything runs in Docker on your machine; nothing touches a cloud account.

**Start here: `student/LAB.md`** (setup, the parts, the questions).

**Telecom Paris 2027:** Parts 0–5 recommended, Part 6 to read (5 min), Part 7 optional; nothing is graded and there is no deadline.

**Set up at home, before the first session** (the setup e-mail gives the deadline). The first build downloads
about 1.5 GB: do it on your home network, not on the school Wi-Fi. Nothing is installed in class.

Quick start (from this folder):

```bash
unzip dataset/velib-lab-data.zip -d student/data   # the Vélib' dataset -> student/data/raw/...
docker compose up -d --build                       # first time: downloads about 1.5 GB (home network)
python3 tools/check_setup.py                       # must end with READY (Docker, memory, disk, images, then the stack)
docker compose exec lab bash                       # then, inside: python part0_land_raw.py
```

**Python versions.** On your laptop you only need `python3` **3.9 or newer** for the two check scripts in `tools/` (the stock macOS `python3` is fine; nothing to install). The lab scripts (`part*.py`, `catchup.py`) run **inside the container**, which has Python 3.12: run them there (`docker compose exec lab bash`), not on the laptop; they stop with a clear message on a Python older than 3.11. The optional `mesh-pair-task/` needs Python 3.10 or newer (its README).

**Your laptop cannot run Docker?** Open the lab in **GitHub Codespaces** (in the browser, from the student repository
given in the setup e-mail): same commands, same `READY`. Do it before the first session too: the first start takes a few minutes.

Between two sessions use `docker compose stop` / `docker compose start` (not `down`): the lab catalog forgets the
tables when its container is recreated. When you are done: `docker compose down -v` (deletes the containers and the lake).

## Contents

| Path | What |
|---|---|
| `student/` | the lab text (`LAB.md`), the scripts you fill in (`part0` … `part5`), `ANSWERS.md` (answers to every question and TODO: open them only after you tried), `catchup.py`, `reset.py`, helpers (`common.py`) |
| `dataset/velib-lab-data.zip` | the dataset (3 MB, 573 JSON files), unzip it into `student/data` |
| `compose.yaml`, `seaweedfs/`, `lab-image/` | the 3 containers: object store, Iceberg REST catalog, lab (Spark, PyIceberg, DuckDB) |
| `tools/check_setup.py` | pre-class check: run it at home before the first session; it ends with READY or lists what is missing (Python 3.9 or newer on the laptop, no package to install) |
| `tools/check_env.py` | running-stack check (called by `check_setup.py`), run on your laptop (Python 3.9 or newer, no package to install) |
| `tools/offline_images.sh` (if present) | optional, not needed for the lab: loads a prebuilt image file **only if** your teacher publishes one (then `docker compose up -d` without `--build`) |
| `mesh-pair-task/` (if present) | optional: the data-contract + policy-as-code exercise of the data mesh lesson (see its `README.md`) |

## Troubleshooting

| Symptom | Fix |
|---|---|
| `check_env.py` FAIL on a port | Another program uses it. Set another port, e.g. `LH_S3_PORT=28933 docker compose up -d` (variables: `LH_S3_PORT`, `LH_FILER_PORT`, `LH_CATALOG_PORT`, `LH_SPARK_UI_PORT`), and run `check_env.py` with the same variables |
| `Dataset not found` | `unzip dataset/velib-lab-data.zip -d student/data` (you must get `student/data/raw/stationfeed/...`) |
| Spark `NotFoundException` / `Table does not exist` | `python catchup.py N` (inside the container), then run the part again |
| A part says "The lake is not at the start of Part N" | Expected when you run a part again or skipped one: answer `Y` (or run `python catchup.py N`), it resets the lake to the start of that part in about 20 s |
| A part fails half-way / wrong counts | `python catchup.py N`, then run the part again |
| `check_setup.py` says "The lab is not started yet" | Normal before the setup: `docker compose up -d --build`, then run it again |
| Out of memory (exit 137) | Give Docker at least 4 GB of memory (Docker Desktop: Settings > Resources > Memory) |
| Every table is gone after `docker compose up -d` | The catalog container was recreated and forgot the tables: `python catchup.py N` |
| Everything is broken | `docker compose down -v && docker compose up -d`, then `python catchup.py N` |
| Windows: `Permission denied` on a `tools/*.sh` script, or very slow file access | Copy the zip into the Ubuntu (WSL 2) home folder (`~/`) and unzip it there with `unzip`, not under `/mnt/c/...`; run scripts as `bash tools/<script>.sh` |
