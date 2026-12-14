# Optional: make the contract and the policy pass (data mesh lesson, about 10–20 min)

Optional and not graded, like the lakehouse lab. Practises two ideas of the 04/01 data mesh lesson with real tools:
a **data contract** checked against the data (ODCS v3.2 + `datacontract-cli`) and one **global policy as code**
(Rego + Open Policy Agent). Works alone or in pairs.

## Setup (once)

`datacontract-cli` needs Python 3.10 or newer: check the version first.
```bash
python3 --version
```
**macOS:** the stock `/usr/bin/python3` is 3.9 and pip then fails with "No matching distribution found"; install a newer Python with Homebrew (or the installer from python.org), then use `python3.12` instead of `python3` in the venv line below.
```bash
brew install python@3.12
```

```bash
python3 -m venv ~/.venvs/mesh                                       # Windows: in the Ubuntu (WSL 2) terminal
source ~/.venvs/mesh/bin/activate
python3 -m pip install "datacontract-cli[duckdb]==1.2.11"            # the version this task was tested with (Python 3.12)
docker pull openpolicyagent/opa:1.22.4                                # OPA runs in Docker, nothing else to install
```

## Files

| File | What |
|---|---|
| `delivery_events.odcs.yaml` | the contract of the lesson + two local servers (`local` = Monday file, `friday` = Friday file) |
| `data/delivery_events.csv` | 40 delivery attempts, delays in minutes (one bad row) |
| `data/delivery_events_seconds.csv` | the same attempts after the producer switched to **seconds** without telling anyone |
| `publish.rego` | the publication policy of the lesson |
| `run.sh` | runs the 4 checks: 1 ODCS lint, 2 data test on Monday, 3 data test on Friday, 4 policy (OPA) |

The names in the CSV files are invented.

## Tasks

1. Run the 4 checks: check 2 is red.
   ```bash
   bash run.sh
   ```
   Read the message: which row, which rule? Is it the data or the contract that is wrong?
2. Check 3 is **green**, yet every delay of Friday is 60 times too big. Add one quality check to
   `delivery_events.odcs.yaml` that turns check 3 red and keeps check 2's result unchanged.
   (Hint: what do you know about a *normal* delay?)
3. Check 4 denies the publication. Give `recipient_name` an access policy so that check 4 returns `[]` **and**
   check 1 stays green. (Adding `access_policy:` at the top fixes OPA but breaks ODCS: why? Where can it go in ODCS,
   and what must change in the policy?)

Bring your answers to the project council or ask on the course channel: there is no file to hand in.
