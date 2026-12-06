# Kafka lab: starter files (exercises 1–4)

Each file runs as it is but does nothing useful yet: fill the `# TODO` lines. Run them from this folder
(`cd student`), in the venv of the lab, after the broker and the topics of README §2 exist.

| File | Exercise | What is given | What you write |
|---|---|---|---|
| `kafka_helpers.py` | all | broker address, `check_broker()` (clear error when the broker is down or a topic is missing) | nothing |
| `ingest_data.py` | 1 | arguments, feed download (with the User-Agent the Vélib' server needs), poll loop | the message (exact schema in the docstring) and `produce` |
| `stations_activity.py` | 2 | consumer, producer, loop, state dict | the change test, `delta_docks`, `produce` |
| `empty_stations.py` | 3 | consumer on `velib-stations`, producer, loop, state dict, the capacities from `--info` | the filter (renting, valid station), the transition test, `event`, `produce` (784 / 770 on the full replay) |
| `alert_empty_stations.py` | 4 | consumer, loop | load the station names, print the alert |

Exercises 5 (archive) and 6 (monitor) are short: start from an empty file, or from the consumer loop of exercise 2.
The archive of exercise 5 is a **raw** archive: write every message as received, one per line, without parsing it
(decode with `errors="replace"` so that bytes which are not UTF-8 do not crash it). So `velib-archive.jsonl` may
contain lines that are not valid JSON (a word typed by hand, a broken message): whoever reads the archive later
must skip them, exactly like exercises 2–4 do. Raw = keep everything; cleaning is the job of the next layer.
Stop any script with **Ctrl+C**: the `finally:` block closes the consumer, so it leaves its group at once and a
restart reads again immediately. Like the solutions of the first version, these starters do not guard against bad
messages: a word typed by hand in a topic crashes them (checkpoint 6 shows how the solutions handle it).
