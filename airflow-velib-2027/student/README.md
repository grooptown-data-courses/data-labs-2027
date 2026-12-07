# Airflow lab (Vélib'): student folder

Build the Vélib' data pipeline (raw → formatted → usage) with **Airflow 3.4**: TaskFlow `@dag` / `@task`,
params, retries, dynamic task mapping, assets. The lab text is **[LAB.md](LAB.md)**.

| File | What |
|---|---|
| `LAB.md` | the lab, Episodes 0 to 6 |
| `compose.yaml` | the official Airflow 3.4.0 Compose file, lines marked `# lab:` (PostgreSQL 19, the lake mount) |
| `dags/ep1_*.py` … `dags/ep5_*.py` | your starter DAG files, with `TODO` lines |
| `dags/lib/lake.py`, `dags/lib/velib.py` | given: lake paths and assets, the pandas data code |
| `check_env.py` | setup check (at home, before the session) → `READY` |
| `check.py [N]` | checks each step and question of Episode N: ✓ / ✗ with a hint, progress in % |
| `my_answers.py` | your answers to the questions |
| `ANSWERS.md` | one folded, explained answer per question (open after you tried) |
| `stage_replay.py` | puts the recorded days (`velib-lab-data.zip`) into `datalake/raw/` |
| `catchup.py 4\|5` | catch up on an episode you could not finish (asks first, never touches your DAGs) |

Created when you run the stack (not part of the lab): `datalake/`, `logs/`, `config/`, `plugins/`, `.env`.

Start:
```bash
python3 check_env.py          # at home, before the session -> READY
docker compose up airflow-init && docker compose up -d
python3 check.py 0            # then open http://localhost:8080 (airflow / airflow)
```
