# Repository checklist: what the teacher's checker looks at (students' version)

*For the ISEP 2027 big data project and the Telecom 2027 Data Mesh project. Written 2026-11-26 by the AI (fix-132,
TODO #222), not yet reviewed by the teacher. Give this page to the students together with the rubric (ISEP: S8;
Telecom: 22/01).*

Before grading, the teacher runs a small program, `project_checker.py`, on a fresh clone of your repository. It
**gives no points**. It produces a checklist that tells the grader where to look ("no Airflow DAG found",
"a password in config.py"). Every line is then checked by a person against the rubric. You can run the same
program yourself and fix what it finds **before milestone M2 and before the final submission**.

## 1. What is checked, and which rubric line it informs

| Check | What the program looks for | ISEP rubric | Telecom rubric |
|---|---|---|---|
| README | a README at the root, long enough, with one heading per topic: goal, data sources, architecture, how to run, results, team (Telecom: data product, contract, governance, how to run, architecture, decisions, retrospective, team: the headings of `docs/README-TEMPLATE.md` of the template repository, which is your report). English or French headings are both accepted | C6 | C6 |
| Docker Compose | every `docker-compose.yml` / `compose.yaml` is valid (`docker compose config`); images pinned to a version (not `latest`); no `privileged: true` | C7 | C5 |
| Secrets (current files) | private keys, cloud keys (GCP service-account JSON, AWS, HMAC), tokens (GitHub, Slack, OpenAI, Anthropic, Google), URLs with a password, `password = "..."`, committed `.env` or key files. Placeholders such as `change_me` or `${VAR}` are fine | C4 | C5 |
| Secrets (git history) | the same, on **every commit** (with the tool gitleaks): a key committed then deleted is still leaked | C4 | C5 |
| `.env` ignored | a `.env` line in `.gitignore` | C4 | C5 |
| Tests | `test_*.py` / `*_test.py` functions, dbt tests, Great Expectations / Soda files | C4 | C5 |
| Pipeline entry point | an Airflow DAG (ISEP: required), or a dbt project, a Makefile, a main script | C1 | C5 |
| Data layers | folders or paths for each layer: raw (bronze, landing) → formatted (fmt, silver, staging) → usage (agg, gold, marts) | C3 | C5 |
| Reproducibility | a run command in a README code block (`make ...`, `docker compose up`, `dbt build`, `python ...`); dependencies pinned (`==` or a lock file); a `.env.example` if the code reads environment variables | C7 | C5 |
| Hygiene | a `.gitignore`; no file over 20 MB (data goes to the lake, not to git) | C4 | C5 |
| Deliverables (Telecom) | `CONTRIBUTIONS.md`, `AI_LOG.md`, CI configuration, ≥ 3 decision records (one `.md` file each in `docs/decisions/` or `docs/adr/`; `0000-template.md` is not counted), ODCS contract files, git tag `v-final`. There is no separate report: the decision records live in the repository | — | C2, C5, C6 |
| Tests run (optional) | your tests are run in an isolated container **without network** | C4 | C5 |

Not checked by the program, always by a person: whether the pipeline really runs end to end, whether the
results are right, the quality of the README (Telecom: product sheet, decisions, retrospective) and of the decisions, who did what (git history, `CONTRIBUTIONS.md`;
ISEP: the viva; Telecom: each student's half of the video, no peer rating, see RUBRIC §3).

## 2. Run it yourself

You need two files, shared in the same folder as this page: `project_checker.py` and the profile of your course,
`big-data-project.yml` (ISEP) or `data-mesh-project.yml` (Telecom). Nothing to ask for: if you only have this page,
go through the table of section 1 by hand, it lists everything the program looks at. The commands below use the ISEP
profile: for Telecom, write `data-mesh-project.yml` instead.

You need Python ≥ 3.9 and PyYAML; Docker is optional (compose check, test run).
Check with `python3 --version`: the stock `python3` of macOS (3.9) is enough for this program. Your own project
may need a newer Python (the labs use 3.12: Homebrew `python@3.12` or python.org); that is a separate venv.

```bash
# macOS / Linux (on Ubuntu, if venv is missing: sudo apt install python3-venv)
python3 -m venv .venv-check && .venv-check/bin/pip install PyYAML
.venv-check/bin/python project_checker.py --profile big-data-project.yml path/to/your/clone
# optional: scan the git history too (install gitleaks first: https://github.com/gitleaks/gitleaks)
.venv-check/bin/python project_checker.py --profile big-data-project.yml path/to/your/clone --git-history
```

On Windows (PowerShell), the launcher is `py` and the venv folder is `Scripts`, not `bin`:

```powershell
py -m venv .venv-check; .venv-check\Scripts\pip install PyYAML
.venv-check\Scripts\python project_checker.py --profile big-data-project.yml path\to\your\clone
```

Run it on a **fresh clone** (`git clone <your repo> /tmp/check`), not on your working folder: files that are
only on your laptop are not in the repository the teacher grades.

## 3. How to read the result

- `[x]` pass · `[~]` look at it · `[ ]` missing or failed · `[i]` information only · `[-]` not checked.
- A `[ ]` can be a **false negative**: the program uses simple rules (heading names, folder names, `DAG(` in a
  Python file). If your DAG is built by a factory, or your layers have other names, say so in the README
  (section "Architecture"): the grader reads it. Nobody loses a point only because the program missed something.
- A **secret found** (current files or history) is a security incident, not a style issue: **rotate the key**
  (deleting the file is not enough, the history keeps it), then tell the teacher. Rewriting the history does not
  revoke a leaked key.
