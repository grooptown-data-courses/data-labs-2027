# Lakehouse lab 2027 (student package)

A lakehouse on your laptop: Apache Iceberg tables on an S3-compatible object store, with Spark, PyIceberg and DuckDB.
Everything runs in Docker on your machine; nothing touches a cloud account.

**Start here: `student/LAB.md`** (setup, the parts, the questions).

**Telecom Paris 2027:** Parts 0–5 recommended, Part 6 to read (5 min), Part 7 optional; nothing is graded and there is no deadline.

**Rodez 2027:** Parts 0 and 1, then Part 2 up to step 2.5, in class on Mon 11/01 (box "Rodez 2027: what to do" of
`student/LAB.md`); the rest is optional, at home.

**Set it up at home, before the first session** (Telecom Paris: before Mon 04/01; Rodez: before Mon 11/01; the install
e-mail gives the commands). The first build downloads about 1.5 GB: use your home network, not the school Wi-Fi.

Quick start (from this folder; Windows: in the Ubuntu WSL 2 terminal):

```bash
python3 -m zipfile -e dataset/velib-lab-data.zip student/data   # the Vélib' dataset -> student/data/raw/...
docker compose up -d --build                       # builds and starts the 3 containers (about 1.5 GB the first time)
python3 tools/check_setup.py                       # must end with READY (Docker, memory, disk, images, then the stack)
docker compose stop                                # until the session
```
In class: start the stack, open a shell inside the lab container, run Part 0 there:
```bash
docker compose up -d
docker compose exec lab bash
python part0_land_raw.py
```

**Python versions.** On your laptop you only need `python3` **3.9 or newer** for the two check scripts in `tools/` (the stock macOS `python3` is fine; nothing to install). The lab scripts (`part*.py`, `catchup.py`) run **inside the container**, which has Python 3.12: run them there (open a shell in it with `docker compose exec lab bash`, as above), not on the laptop; they stop with a clear message on a Python older than 3.11. The optional `mesh-pair-task/` needs Python 3.10 or newer (its README).

**Your laptop cannot run Docker?** Open the student repository in **GitHub Codespaces** (*Code > Codespaces* on its
GitHub page) before the session: the build runs on GitHub's network; same commands, same `READY`.

Between two sessions stop and start the containers (never `down`): the lab catalog forgets the tables when its
container is recreated.
```bash
docker compose stop
docker compose start
```
When you are done (deletes the containers and the lake):
```bash
docker compose down -v
```

## Contents

| Path | What |
|---|---|
| `student/` | the lab text (`LAB.md`), the scripts you fill in (`part0` … `part5`), `ANSWERS.md` (answers to every question and TODO: open them only after you tried), `catchup.py`, `reset.py`, helpers (`common.py`) |
| `dataset/velib-lab-data.zip` | the dataset (3 MB, 573 JSON files), unzip it into `student/data` |
| `compose.yaml`, `seaweedfs/`, `lab-image/` | the 3 containers: object store, Iceberg REST catalog, lab (Spark, PyIceberg, DuckDB) |
| `tools/check_setup.py` | setup check: run it once the containers are up; it ends with READY or lists what is missing (Python 3.9 or newer on the laptop, no package to install) |
| `tools/check_env.py` | running-stack check (called by `check_setup.py`), run on your laptop (Python 3.9 or newer, no package to install) |
| `mesh-pair-task/` (if present) | optional: the data-contract + policy-as-code exercise of the data mesh lesson (see its `README.md`) |

## Troubleshooting

| Symptom | Fix |
|---|---|
| `check_env.py` FAIL on a port | Another program uses it. Set another port, e.g. `LH_S3_PORT=28933 docker compose up -d` (variables: `LH_S3_PORT`, `LH_FILER_PORT`, `LH_CATALOG_PORT`, `LH_SPARK_UI_PORT`), and run `check_env.py` with the same variables |
| `Dataset not found` | `python3 -m zipfile -e dataset/velib-lab-data.zip student/data` (you must get `student/data/raw/stationfeed/...`) |
| Spark `NotFoundException` / `Table does not exist` | `python catchup.py N` (inside the container), then run the part again |
| A part says "The lake is not at the start of Part N" | Expected when you run a part again or skipped one: answer `Y` (or run `python catchup.py N`), it resets the lake to the start of that part in about 20 s |
| A part fails half-way / wrong counts | `python catchup.py N`, then run the part again |
| `check_setup.py` says "The lab is not started yet" | Normal before the setup: `docker compose up -d --build`, then run it again |
| Out of memory (exit 137) | Set Docker to 5 GB of memory (Docker Desktop: Settings > Resources > Memory; Windows WSL 2: `memory=5GB` in `.wslconfig`) and stop your other Docker stacks |
| Every table is gone after `docker compose up -d` | The catalog container was recreated and forgot the tables: `python catchup.py N` |
| Everything is broken | `docker compose down -v && docker compose up -d`, then `python catchup.py N` |
| Windows: `Permission denied` on a `tools/*.sh` script, or very slow file access | Copy the zip into the Ubuntu (WSL 2) home folder (`~/`) and unzip it there (`python3 -m zipfile -e velib-lab-data.zip …`), not under `/mnt/c/...`; run scripts as `bash tools/<script>.sh` |
