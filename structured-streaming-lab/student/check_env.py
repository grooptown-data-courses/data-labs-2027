"""Run this FIRST:  python check_env.py   (about 1-2 minutes the first time: Spark downloads the Kafka connector).
It tells you what is missing for the Structured Streaming lab, and the exact command that fixes each FAIL line.
Read-only: it never changes a topic or a file. Last line READY (exit code 0) or NOT READY (exit code 1)."""
import os
import platform
import shutil
import socket
import subprocess
import sys
from pathlib import Path

ok = True


def report(label, good, detail=""):
    global ok
    ok = ok and good
    print(("  OK   " if good else "  FAIL ") + label + (f"  ({detail})" if detail else ""))


def offer_to_stop_others(mine, emit, need_gb=0):
    """Other running Docker containers (not of this lab): list them with their memory and offer to stop them.

    mine: IDs, names or compose project names of THIS lab's containers (never stopped); need_gb: memory the lab needs
    (0 = not shown); emit(level, what, hint): level = "OK" / "WARN" / "FAIL". Returns the names it stopped.
    Asks "Stop these N other containers ...? [y/N]" (default No) only in a terminal. --yes or LAB_STOP_OTHERS=1 stops
    without asking; LAB_STOP_OTHERS=0, CI or no terminal (teacher scripts, pipes): a WARN line only, never a stop.
    Only `docker stop` (never rm, never a volume); prints the `docker start ...` line that brings them back.
    Same copy in every lab check that uses Docker.
    """
    import os
    import re
    import subprocess
    import sys

    def sh(cmd, timeout=60):
        try:
            p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
            return p.returncode, p.stdout.strip()
        except (OSError, subprocess.SubprocessError) as e:
            return 1, str(e)

    def gb(size):  # "512.3MiB" / "1.2GB" -> GB (GiB)
        m = re.match(r"\s*([\d.]+)\s*([kKMGT]?i?B)", size or "")
        exp = {"b": 0, "k": 1, "m": 2, "g": 3, "t": 4}
        return float(m.group(1)) * 1024 ** exp[m.group(2)[0].lower()] / 1024 ** 3 if m else 0.0

    def used():  # {container name: GB} of every running container
        rc, out = sh(["docker", "stats", "--no-stream", "--format", "{{.Name}}\t{{.MemUsage}}"], timeout=90)
        return {ln.split("\t")[0]: gb(ln.split("\t")[1].split("/")[0]) for ln in out.splitlines() if "\t" in ln} if rc == 0 else {}

    def size(x):
        return f"{x:.1f} GB" if x >= 1 else f"{x * 1024:.0f} MB"

    keep = {str(x) for x in mine if x}
    rc, out = sh(["docker", "ps", "--no-trunc", "--format", '{{.ID}}\t{{.Names}}\t{{.Label "com.docker.compose.project"}}'])
    if rc != 0:
        return []
    others = []
    for ln in out.splitlines():
        cid, name, project = (ln.split("\t") + ["", "", ""])[:3]
        if not keep.intersection({cid, cid[:12], name, project}):
            others.append((name, project))
    rc, out = sh(["docker", "info", "--format", "{{.MemTotal}}"])
    total = int(out) / 1024 ** 3 if rc == 0 and out.isdigit() else 0.0
    if not others:
        emit("OK", "no other Docker container running", "")
        return []
    mem = used()
    names = [n for n, _ in others]
    theirs = sum(mem.get(n, 0.0) for n in names)
    free = total - sum(mem.values()) if total else 0.0
    what = f"{len(names)} other running container(s), not of this lab: they use {size(theirs)}"
    if total:
        what += f" of Docker's {total:.1f} GB ({free:.1f} GB free" + (f", this lab needs about {need_gb:g} GB)" if need_gb else ")")
    stop, start = "docker stop " + " ".join(names), "docker start " + " ".join(names)
    flag = os.environ.get("LAB_STOP_OTHERS", "").strip().lower()
    if "--yes" in sys.argv[1:] or flag in ("1", "y", "yes", "true"):
        go = True
    elif flag in ("0", "n", "no", "false") or os.environ.get("CI") or not (sys.stdin.isatty() and sys.stdout.isatty()):
        go = None
    else:
        go = False
    emit("WARN", what, f"to free memory: {stop}   (to get them back later: {start})" if go is None else "")
    for n, project in others:
        print(f"      - {n}" + (f" (stack {project})" if project else "") + (f": {size(mem[n])}" if n in mem else ""))
    if go is None:
        return []
    if go is False:
        try:
            go = input(f"  ? Stop these {len(names)} other containers to free memory for this lab? [y/N] ").strip().lower() in ("y", "yes")
        except (EOFError, KeyboardInterrupt):
            print()
            go = False
    if not go:
        print(f"      left running. If this lab is slow or killed: {stop}")
        return []
    rc, out = sh(["docker", "stop"] + names, timeout=300)
    stopped = [n for n in names if n in out.split()] if rc != 0 else names
    after = used()
    left = total - sum(after.values()) if total else 0.0
    emit("OK" if stopped else "WARN", f"stopped {len(stopped)} other container(s) (nothing deleted)"
         + (f": {left:.1f} GB of Docker memory free now" if total else ""), "" if stopped else f"docker stop failed: {out[:120]}")
    if stopped:
        print(f"      to start them again after the lab: docker start {' '.join(stopped)}")
    return stopped


print("Checking your machine for the Structured Streaming lab...")
print(f"  Python: {sys.executable}")
if sys.version_info < (3, 11):
    print(f"  FAIL Python 3.11 or newer  (this is {platform.python_version()}: LAB.md Setup step 1, "
          "recreate the venv with python3.12 -m venv .venv)")
    sys.exit("\nNOT READY: fix the Python first, then run this script again.")
if sys.prefix == sys.base_prefix:
    print("  NOTE no virtual environment is active (LAB.md Setup step 1: source .venv/bin/activate)")
py_ok = True
try:
    import pyspark
    from importlib.metadata import metadata
    need = (metadata("pyspark")["Requires-Python"] or ">=3.9").replace(">=", "").split(",")[0]
    py_ok = sys.version_info[:2] >= tuple(int(x) for x in need.split(".")[:2])
    report(f"Python {need} or newer (needed by pyspark {pyspark.__version__})", py_ok, platform.python_version())
    report("pyspark is installed", True, pyspark.__version__)
except ImportError:
    pyspark = None
    report("pyspark is installed", False, "run: pip install -r requirements.txt")
for mod in ("pandas", "pyarrow", "confluent_kafka"):
    try:
        m = __import__(mod)
        report(f"{mod} is installed", True, m.__version__)
    except ImportError:
        report(f"{mod} is installed", False, "run: pip install -r requirements.txt   (" +
               ("fill_topic.py and live_producer.py need it)" if mod == "confluent_kafka" else "Part 3 needs it)"))
try:
    import pyarrow
    if pyspark and int(pyspark.__version__.split(".")[0]) == 3 and int(pyarrow.__version__.split(".")[0]) >= 15:
        report("pyarrow compatible with PySpark 3.5", False,
               "Part 3 fails with this pair: pip install pyspark==3.5.10 pandas==2.1.4 pyarrow==14.0.2 'numpy<2'")
except ImportError:
    pass

java = shutil.which("java")
if java:
    out = subprocess.run([java, "-version"], capture_output=True, text=True).stderr.splitlines()[0]
    major = int(out.split('"')[1].split(".")[0]) if '"' in out else 0
    need_java = 17 if pyspark and int(pyspark.__version__.split(".")[0]) >= 4 else 8
    report(f"Java {need_java} or newer", major >= need_java, out)
else:
    report("Java is installed", False, "Spark needs a JDK: install Temurin/OpenJDK 17 and reopen the terminal")

here = Path(__file__).resolve().parent
data_dir = Path(os.environ.get("VELIB_DATA", here / "data"))
n_raw = len(list((data_dir / "raw").rglob("*.json"))) if (data_dir / "raw").exists() else 0
report("dataset unzipped in ./data (same zip as Day 1)", n_raw == 573, f"{n_raw} JSON files found, expected 573" + (
    "" if n_raw == 573 else ": run python -m zipfile -e velib-lab-data.zip data"))

host, port = os.environ.get("BOOTSTRAP", "127.0.0.1:9092").rsplit(":", 1)
try:
    socket.create_connection((host, int(port)), timeout=3).close()
    report("Kafka broker answers", True, f"{host}:{port}")
    broker = True
except OSError:
    report("Kafka broker answers", False, f"nothing at {host}:{port}: not started yet. Start the Kafka lab broker: "
           "cd ../../kafka-lab-velib-2027 && docker compose up -d   (LAB.md Setup step 4)")
    broker = False

if shutil.which("docker") and subprocess.run(["docker", "info"], capture_output=True).returncode == 0:
    def emit_docker(level, what, hint):
        if level == "FAIL":
            report(what, False, hint)
        else:
            print(("  OK   " if level == "OK" else "  WARN ") + what + (f"  ({hint})" if hint else ""))
    # the Kafka lab broker (container "kafka") is part of this lab: never offered for a stop
    offer_to_stop_others([os.environ.get("KAFKA_CONTAINER", "kafka")], emit_docker, 0)

topics_ok = False
if broker and n_raw == 573:
    try:
        import kafka_feed as kf
        state, detail = kf.topic_state()
        topics_ok = state == "replay" or state.startswith("replay_x")
        fix = {"missing": "run: python fill_topic.py", "empty": "run: python fill_topic.py",
               "other": "run: python fill_topic.py  (it offers to recreate the topic with the replay only)"}
        report(f"topic {kf.TOPIC} holds the replay (114 000 messages)", topics_ok,
               detail + ("" if topics_ok else ": " + fix.get(state, "run: python fill_topic.py")))
        if state.startswith("replay_x"):
            print("  NOTE the replay was sent more than once: fine, the watermark of Part 1 drops the copies")
        live = kf.LIVE_TOPIC in kf.topics()
        report(f"topic {kf.LIVE_TOPIC} exists (Part 0)", live, "" if live else "run: python fill_topic.py")
        topics_ok = topics_ok and live
    except SystemExit as exc:          # kafka_feed stops with a message (no client, no broker)
        report("Kafka topics", False, (str(exc).splitlines() or ["kafka_feed stopped"])[0])
    except Exception as exc:           # noqa: BLE001 - e.g. a KafkaException: one FAIL line, never a stack trace
        report("Kafka topics", False, f"{type(exc).__name__}: {str(exc)[:150]}")

if pyspark and java and py_ok and broker and topics_ok:
    try:
        from common import BOOTSTRAP, TOPIC, get_spark
        spark = get_spark("check-env")
        spark.sparkContext.setLogLevel("ERROR")
        n = spark.read.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP).option("subscribe", TOPIC).load().count()
        report(f"Spark (with its Kafka connector) reads topic {TOPIC}", n >= 114000, f"{n} messages")
        spark.stop()
    except Exception as exc:    # noqa: BLE001 - show any problem to the student
        report("Spark starts and loads the Kafka connector", False, str(exc).splitlines()[0][:150] +
               "  (no internet? LAB.md 'If something goes wrong', VELIB_KAFKA_JARS)")
elif pyspark and java and broker:
    print("  SKIP Spark + Kafka connector test: fix the FAIL lines above first")

print("\nREADY. All good, you can start." if ok else
      "\nNOT READY: fix the FAIL lines above, then run this script again (or call the teacher).")
sys.exit(0 if ok else 1)
