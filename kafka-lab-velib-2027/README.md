# Kafka lab: the Vélib' stations as a stream

Start here: **[`student/README.md`](student/README.md)**. Everything you run is in `student/`.

```bash
cd student
python3 -m venv .venv && source .venv/bin/activate   # Python 3.10 or newer (Setup step 1 of student/README.md)
pip install -r requirements.txt
docker compose up -d                                  # the Kafka broker (docker-compose.yml, in this folder)
python -m zipfile -e velib-lab-data.zip data
python check_env.py                                   # READY? go to exercise 0
```

| File | What |
|---|---|
| `docker-compose.yml` | one Apache Kafka 4.4 broker (KRaft), `127.0.0.1:9092`, container `kafka` |
| `student/README.md` | the lab: setup, then exercises 0 to 8 |
| `student/ex1_ingest.py` … `ex8_lag.py` | your files: fill the `# TODO` lines |
| `student/check.py` | `python check.py N`: checks exercise N, `python check.py`: progress of the whole lab |
| `student/catchup.py` | `python catchup.py N`: starts you at exercise N (asks first, never touches your code) |
| `student/ANSWERS.md` | the answers to the questions, folded |
