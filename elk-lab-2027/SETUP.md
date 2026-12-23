# Setup guide (students): Elasticsearch + Kibana 9.5.7 for the ELK lab 2027

Do this **before** the session (30 min, including a ~2 GB download: the Elasticsearch image is 1.04 GB). You are ready when
this check prints `READY` (core lab; add `--advanced` for the advanced lab):

```bash
python tools/check_env.py
```

Two ways to get a cluster. **Option 1 (local Docker) is the default**: it is free, needs no account and works
offline. Option 2 (Elastic Cloud trial) is the fallback when your laptop is too small.

> **Laptop too small, before Option 2?** Route 2 is **GitHub Codespaces**, in the browser, same commands and same check: on the page of the
> student repository, *Code > Codespaces > Create codespace on main*, then in its terminal:
>
> ```bash
> bash .devcontainer/setup_lab.sh elk-lab-2027
> ```
>
> then the `cd` and `source` lines it prints (README of the student repository, §2; stop the codespace when you
> are done).

## 0. What you need on your laptop

| | Core lab (ISEP) | Advanced lab (Telecom) |
|---|---|---|
| RAM given to Docker | ≥ 5 GB | ≥ 6 GB for the stack alone, **8 GB recommended** (local embedding model) |
| Free disk | ~5 GB | ~6 GB |
| Software | Docker Desktop (macOS / Windows) or Docker Engine + compose plugin (Linux); Python ≥ 3.10; a browser | same |

Docker Desktop: *Settings > Resources > Memory*. With 8 GB of RAM in total on the laptop, the advanced profile is
tight: close the browser tabs you do not need, or use option 2.

### Step 1: Python 3.10 or newer, in a venv, BEFORE any `pip install`

The `elasticsearch` 9.x client needs **Python >= 3.10**: with an older Python, `pip` fails with "No matching
distribution found for elasticsearch". So check the version and create the venv **first**, from the lab folder:
```bash
python3 --version                    # must print 3.10 or newer
python3 -m venv .venv                # macOS stock Python is 3.9: brew install python@3.12, then python3.12 -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate, then the same check
python tools/check_env.py --python
```
- **macOS**: `/usr/bin/python3` is 3.9 on many Macs. Install a newer one (Homebrew, or the installer from python.org)
  and create the venv with it:
  ```bash
  brew install python@3.12
  python3.12 -m venv .venv
  ```
- **Ubuntu / WSL**: the venv line above; if it fails, install the venv module first (Ubuntu 22.04+ has 3.10+):
  ```bash
  sudo apt install python3-venv
  ```
- **Windows** (PowerShell; any 3.10+):
  ```powershell
  py -3.12 -m venv .venv
  .venv\Scripts\activate
  ```
- `check_env.py --python` must print `[OK  ] Python >= 3.10`. If it says FAIL, delete `.venv` and create it again with
  the newer interpreter: the venv keeps the Python it was created with.

### Step 2: the client, in the activated venv

```bash
pip install "elasticsearch>=9.5,<10"
```
The lab scripts use only this client and the standard library. In every new terminal:
```bash
source .venv/bin/activate
```

Lab data: the Vélib' replay `velib-lab-data.zip` (3 MB, the same file as the PySpark lab). Put it in `data/` (or keep the
course repository layout, where it is found in `../pyspark-lab/dataset/`). The other data files are already in `data/`.

## Option 1 (default): local Docker Compose

```bash
cd compose
python make_env.py                 # core lab
# or: python make_env.py --advanced   (advanced lab: ES 4 GB, heap 768 MB, 2 GB for ML models)
docker compose up -d               # first time: downloads the images, then ~1-2 min to start
cd ..
python tools/check_env.py          # or --advanced
```

- `make_env.py` writes `compose/.env` with **random passwords** (user `elastic`). This file is git-ignored: never commit
  it and never paste it anywhere. To read your password: open `compose/.env` (`ELASTIC_PASSWORD=…`).
- Elasticsearch: http://localhost:9200 · **Kibana: <http://localhost:5601>**, log in as `elastic` with that password.
  The lab works in **Dev Tools**: <http://localhost:5601/app/dev_tools#/console>. `tools/check_env.py` prints
  the exact links of your stack at the end (other ports if you changed them). First thing in the Console:
  **Import requests** > `student/console_start.txt` (the step headers; `student/LAB.md`, "How you know you are right").
- Ports are bound to `127.0.0.1` only: nobody else on the Wi-Fi can reach your cluster. Busy ports? From `compose/`, write new ports, then recreate the stack:
  ```bash
  python make_env.py --force --es-port 9201 --kibana-port 5602
  docker compose down -v
  docker compose up -d
  ```
- Security is on (user + password), but plain HTTP without TLS. This is the same trade-off as Elastic's own `start-local`
  script. Fine on localhost, **never in production**.
- The cluster starts with a **30-day trial licence** (all features). The core lab works on the free Basic licence
  (tested). The **advanced lab needs a live trial**: on Basic, the local ML model, semantic search, RRF and Agent
  Builder are refused (HTTP 403). The 30 days run from the first start, so **create the cluster less than 30 days
  before the session**. `docker compose down -v` deletes the data **and** the trial, and the next `up -d` starts
  a new one.
- Cluster on the free Basic licence (your own install, or `LICENSE=basic` in `.env`)? Start the 30-day trial once,
  in Kibana Dev Tools (<http://localhost:5601/app/dev_tools#/console>): `POST _license/start_trial?acknowledge=true` (answer `"trial_was_started": true`; check with
  `GET _license`). It works only once per cluster: a second call answers HTTP 403 "Trial was already activated".

Daily use:
```bash
docker compose stop        # free the RAM, keep everything
docker compose start
docker compose down -v     # delete everything (data, trial): start again from scratch
```

### Start again from zero

Doing the lab a second time, or on a laptop someone already used? `student/check.py` reads what it finds: the
indices kept in the Docker volume and the newest `console_export*.txt` of your Downloads folder. Old ones give a
**false 100%**. The checker warns you (`⚠ STATE FROM AN EARLIER RUN` for indices, templates, pipelines or the Kibana dashboard made before your copy of the lab,
`⚠ OLD EXPORT` for an export saved before it), but start clean:

```bash
cd compose
docker compose down -v                      # deletes the old indices, pipelines, dashboard (and the trial)
docker compose up -d                        # new empty cluster, 1-2 min
cd ..
mkdir -p ~/old-console-exports
mv ~/Downloads/console_export*.txt ~/old-console-exports/   # Windows: move them by hand
python tools/check_env.py                   # READY
python student/check.py 1                   # every step '·' (empty): nothing is left from before
```

Then in the Kibana Console: **Import requests** > `student/console_start.txt` again (the new Kibana starts empty).
Want to jump to a later episode instead of redoing the first ones? `python student/catchup.py N` builds what Episode
N needs (it asks before replacing anything); the checker still shows only your own requests as ✓.

### Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `check_env` FAIL on Elasticsearch, `docker compose ps` shows `es` exited with code 137 | out of memory: give Docker more RAM, close other containers, or use option 2 |
| `check_env` FAIL "Kibana up but Elasticsearch unreachable" | Elasticsearch is stopped or was killed: `docker compose ps`, read the lines above it, then `docker compose up -d` |
| Kibana "server is not ready yet" | wait 1–2 min after `up -d`; `docker compose logs -f kibana` |
| `kibana` exited with code 137 or restarts in a loop (`docker compose ps`) | Kibana hit its memory cap. The cap is 2 GiB since 2026-11-28 (it peaked at 1.30 of 1.465 GiB before). An older `.env` still says `KIBANA_MEM_LIMIT=1500m`: change it to `2g`, then `docker compose up -d kibana`. Check with `docker stats --no-stream` |
| Advanced lab: a second model (ELSER, Elastic Rerank) is refused with HTTP 429, or the node is killed | the lab keeps **one ML model at a time**: E5 (~1.5 GB), ELSER (~2.1 GB) and Elastic Rerank (~1.8 GB) do not fit together. Stop the one you no longer need (`POST _ml/trained_models/<deployment_id>/deployment/_stop`) before starting the next. ELSER and the reranker are shown by the teacher from recorded outputs |
| `make_env.py` refuses: `.env exists` | you already have one: keep it. `--force` makes new passwords, so then do `docker compose down -v` (the old volume keeps the old passwords) |
| Advanced lab: model deployment refused (HTTP 429, "not enough memory") | you started with the core profile: `python make_env.py --advanced --force`, `docker compose down -v`, `up -d` |
| Advanced lab: indexing fails with HTTP 409 "inference canceled as process is stopping" | the laptop ran out of RAM and Linux killed the model process. Free memory (other containers, apps), then redo the step |
| Apple Silicon / ARM | nothing to do: the images are multi-architecture (arm64 + amd64) |

## Option 2: Elastic Cloud trial (alternative)

- **14-day free trial, no credit card**, from https://www.elastic.co/cloud/cloud-trial-overview (checked 2026-11-25).
- Create a deployment (hosted Elasticsearch, the same 9.x version as the lab if offered; pick a European region),
  then in Kibana create an **API key** (Stack Management > API keys, `<your Kibana URL>/app/management/security/api_keys`) and note the Elasticsearch and Kibana endpoints.
- Point the lab scripts at it, instead of `compose/.env`:
  ```bash
  export ES_URL=https://<your-deployment>.es.<region>.<provider>.elastic.cloud:443
  export KIBANA_URL=https://<your-deployment>.kb.<region>.<provider>.elastic.cloud:443
  export ES_API_KEY=<the "encoded" value>        # never commit it
  python tools/check_env.py --advanced
  ```
- Limits we could **not** verify (check them on the trial page when you sign up): the exact size of the trial
  deployment, the ML capacity it gives for the embedding model, and what happens to the data after 14 days.
  After the trial the deployment costs money: **delete it** at the end of the course.
- Some details differ from local: the preconfigured inference endpoints may run on Elastic's managed inference service
  instead of your own nodes. The lab's `lab-e5-small` endpoint (service `elasticsearch`) needs ML capacity in the
  deployment.

## Check

```text
$ python tools/check_env.py --advanced
[OK  ] Python >= 3.10: 3.12.x
[OK  ] elasticsearch Python client 9.x: 9.5.1
[OK  ] Docker memory >= 6 GB: …
[OK  ] compose/.env exists
[OK  ] Elasticsearch 9.x: 9.5.7
[OK  ] cluster health: green
[OK  ] licence for semantic_text / RRF / local ML: trial
[OK  ] ML memory for multilingual-e5-small (~1.5 GB): 2048mb
[OK  ] Kibana at http://127.0.0.1:5601: 9.5.7 available
[OK  ] Agent Builder API: HTTP 200
[OK  ] velib-lab-data.zip: …
…
READY
```
(`yellow` = an index asks for a replica, which a single node can never allocate: harmless here, but every lab
index sets `"number_of_replicas": 0` to stay `green`.)
`check_env.py` never prints a password or a key. If something FAILs, its line tells you what to do.

**Other Docker stacks still running?** Elasticsearch needs most of Docker's memory: `check_env.py` lists the containers of other labs that are still up, with their memory, and asks `Stop these N other containers to free memory for this lab? [y/N]`: `y` stops them (only stopped, nothing deleted; it prints the `docker start …` line that brings them back), Enter keeps them; `--yes` stops them without asking.
