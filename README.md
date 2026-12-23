# Course labs 2027 (student repository)

Labs of Thibaut de Broca's data engineering courses (ISEP, Telecom Paris, 3iL Rodez). One folder per lab, plus `project-checker/` for the projects.
Repository: https://github.com/grooptown-data-courses/data-labs-2027

## 1. Default: set up at home, before the session
Every lab downloads things the first time (Docker images, Python packages: 0.5 to 3 GB). Do it **at home**, on
your own network, before the deadline given in the setup e-mail (usually 2 days before the session):

1. Install the tools listed in the setup e-mail (Docker Desktop or Docker Engine with Compose v2, Python 3.12,
   Git; Java 21 only for the JDBC lab).
2. Get this repository: `git clone https://github.com/grooptown-data-courses/data-labs-2027` (or *Code > Download ZIP*). Later updates: `git pull`.
3. Open the lab folder, follow its setup section (table below) until the check prints its READY line.
4. Send the READY line (copy-paste of the last lines, or a screenshot) as the setup e-mail asks.

Windows: work in the Ubuntu (WSL 2) terminal, inside your WSL home folder (`~`), not under `/mnt/c/...`.

## 2. Your laptop cannot do it? Use GitHub Codespaces (browser only, nothing to install)
Order of the routes, for every lab: **1. your laptop** (section 1) → **2. GitHub Codespaces** (this section) →
3. Google Colab, last resort, PySpark lab only (`pyspark-lab/student/LAB.md`, route C).
Codespaces gives you a Linux machine in the browser with the same tools (Docker, Python, Java) already installed,
so the commands of the lab texts are the same. Use it if your laptop is too small, locked, or the install fails.

[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/grooptown-data-courses/data-labs-2027)

1. Sign in to GitHub (free account).
2. Click the badge, or *Code > Codespaces > Create codespace on main*. This opens the **default configuration**:
   every tool of every lab, but no lab installed yet. In its terminal, set up your lab with one command:

   ```bash
   bash .devcontainer/setup_lab.sh <lab folder>
   ```

   (without a folder name it prints the list), then run the `cd` and `source` lines it prints, then the lab's
   check (table below). The first set-up takes a few minutes (it installs the lab's Python packages).
   Other way: *Code > Codespaces > ... > New with options*, choose the **Dev container configuration** of your lab
   (`.devcontainer/<lab>/devcontainer.json`), then *Create codespace*: the lab is installed when it opens.
3. Web pages (Spark UI, Kibana, Airflow, pgAdmin...) open from the *Ports* tab.
4. **Stop the codespace when you are done** (*Codespaces* menu > *Stop current codespace*, or
   https://github.com/codespaces). A personal GitHub Free account has a monthly free quota (120 hours of compute
   and 15 GB-month of storage on
   [GitHub's billing page](https://docs.github.com/en/billing/concepts/product-billing/github-codespaces)), and a
   bigger machine uses it faster: a 4-core machine counts twice as fast as a 2-core one. Delete the codespace after
   the course.

## 3. The labs

| Folder | For | Start with | READY check | Codespace |
|---|---|---|---|---|
| `pyspark-lab/` | Rodez D1 | `pyspark-lab/student/LAB.md` | cd student; python check_env.py -> All good | 4-core |
| `kafka-lab-velib-2027/` | Rodez D2, ISEP | `kafka-lab-velib-2027/student/README.md` | cd student; python check_env.py -> READY (progress: python check.py) | 4-core |
| `structured-streaming-lab/` | Rodez D2 | `structured-streaming-lab/student/LAB.md` | cd student; python fill_topic.py; python check_env.py -> All good (progress: python check_results.py) | 4-core |
| `dbt-lab-2027/` | Rodez D2, Telecom 25/01, ISEP S13 | `dbt-lab-2027/student/LAB.md` | cd student; python check_env.py -> READY (progress: python check.py) | 2-core |
| `lakehouse-lab-2027/` | Telecom homework, Rodez D1, ISEP self-study | `lakehouse-lab-2027/student/LAB.md` | python3 tools/check_setup.py -> READY | 4-core |
| `elk-lab-2027/` | Telecom 26/01, ISEP S12 | `elk-lab-2027/SETUP.md` then student/LAB.md (progress: python student/check.py) | python tools/check_env.py --python (before pip), then python tools/check_env.py -> READY | 4-core |
| `airflow-velib-2027/` | Telecom 22/01, ISEP S11 | `airflow-velib-2027/student/LAB.md` | cd student; python3 check_env.py -> READY (progress: python3 check.py) | 4-core |
| `mongodb-lab-2027/` | ISEP S9 | `mongodb-lab-2027/student/LAB.md` | python3 tools/check_env.py -> All good | 2-core |
| `neo4j-lab-2027/` | ISEP S14 | `neo4j-lab-2027/student/LAB.md` | python tools/check_env.py -> Ready for the lab. | 2-core |
| `cassandra-demo-2027/` | ISEP (optional take-home) | `cassandra-demo-2027/student/TASKS.md` | python3 check_env.py --cluster | 4-core |
| `spark-python-2027/` | ISEP S13 | `spark-python-2027/student/LAB.md` | cd student; python tools/check_env.py -> READY | 4-core |
| `relational-labs-2027/` | ISEP S1-7 | `relational-labs-2027/install-guide-2027.md` then LAB-1-2027.md | python3 tools/check_env.py -> READY for Lab 1 (progress: python3 tools/check.py --lab 1) | 2-core |
| `jdbc-lab/` | ISEP S7 | `jdbc-lab/LAB-3-2027.md` | docker compose up -d --wait; java -version (21); progress: python3 tools/check.py | 2-core |
| `agentic-ai-2027/` | Telecom / Rodez (optional) | `agentic-ai-2027/student/LAB.md` | cd student/kit; pytest -q | 2-core |
| `differentiation-kit-2027/` | Rodez (stretch tasks) | `differentiation-kit-2027/stretch/<lab>/STRETCH.md` | - | - |
| `project-checker/` | Telecom Data Mesh project, ISEP project | `project-checker/STUDENT-CHECKLIST.md` | python3 project_checker.py --help (needs PyYAML, see STUDENT-CHECKLIST.md §2) | - |

The Vélib' dataset of several labs is `pyspark-lab/dataset/velib-lab-data.zip` (3 MB, ODbL); some labs keep a copy
next to their text.

## 4. Rules
- Never commit passwords, keys or `.env` files. The passwords written in the lab files are local, classroom-only ones.
- Solutions are not in this repository. Your teacher adds some during or after the sessions: `git pull`.
