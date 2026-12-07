"""Setup check of the Kafka lab: run it until it prints READY.

    python check_env.py

Python version, venv, Kafka client, Docker, its memory, other running containers and any broker
killed for lack of memory (OOM, exit 137), the broker, a produce/consume round trip, the dataset.
Works with any python3 (it says clearly what to do when the Python is too old or the venv is missing).
"""
import os
import shutil
import subprocess
import sys
import time
import uuid
from pathlib import Path

HERE = Path(__file__).resolve().parent
TTY = sys.stdout.isatty() and not os.environ.get("NO_COLOR")
G, R, Y, B, D, E = (("\033[32m", "\033[31m", "\033[33m", "\033[1m", "\033[2m", "\033[0m") if TTY else ("",) * 6)
problems = []


def line(ok, text, fix=""):
    mark = f"{G}✓{E}" if ok else f"{R}✗{E}"
    print(f"  {mark} {text}")
    if not ok:
        problems.append(text)
        if fix:
            print(f"{D}      → {fix}{E}")
    return ok


def emit(level, what, hint):
    """Adapter for the memory check below: OK = ✓, WARN = ! (not counted as a problem), FAIL = ✗."""
    if level == "WARN":
        print(f"  {Y}!{E} {what}" + (f"\n{D}      → {hint}{E}" if hint else ""))
    else:
        line(level == "OK", what, hint)


def check_docker_memory(compose, cwd, emit, min_gb=None, need=""):
    """Docker memory, other running containers, and containers of THIS lab killed for lack of memory.

    Returns True when a container of this lab was found killed (OOMKilled or exit 137).

    compose: the `docker compose ...` command of the lab (with -p if any); cwd: the folder of its compose file;
    emit(level, what, hint): level = "OK" / "WARN" / "FAIL". Same check in the Airflow, ELK, lakehouse,
    Neo4j, Kafka and MongoDB labs: an out-of-memory kill shows up as exit code 137 / OOMKilled=true, often with no clear error in the logs.
    """
    def sh(cmd):
        try:
            p = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, timeout=30)
            return p.returncode, p.stdout.strip()
        except (OSError, subprocess.SubprocessError) as e:
            return 1, str(e)

    fix_mem = "Docker Desktop > Settings > Resources > Memory (Windows: .wslconfig)"
    if min_gb:
        rc, out = sh(["docker", "info", "--format", "{{.MemTotal}}"])
        if rc == 0 and out.isdigit():
            gb = int(out) / 1024 ** 3
            emit("OK" if gb >= min_gb else "WARN", f"Docker memory {gb:.1f} GB",
                 "" if gb >= min_gb else f"{need}: give Docker >= {min_gb:g} GB ({fix_mem}) and stop other stacks")
    rc, out = sh(list(compose) + ["ps", "-a", "-q"])
    mine = set(out.split()) if rc == 0 else set()
    rc, out = sh(["docker", "ps", "--no-trunc", "--format", "{{.ID}} {{.Names}}"])
    others = [ln.split(" ", 1)[1] for ln in out.splitlines() if " " in ln and ln.split(" ", 1)[0] not in mine] if rc == 0 else []
    if others:
        emit("WARN", f"{len(others)} other running container(s): " + ", ".join(others[:5]) + (" ..." if len(others) > 5 else ""),
             "they share Docker's memory: stop them (docker compose down in their folder) if this lab is slow or killed")
    if not mine:
        return False
    rc, out = sh(["docker", "inspect", "--format",
                  "{{.Name}} {{.State.Status}} {{.State.ExitCode}} {{.State.OOMKilled}} {{.RestartCount}}"] + sorted(mine))
    killed = False
    for ln in out.splitlines() if rc == 0 else []:
        name, status, code, oom, restarts = (ln.split() + ["", "", "", "", "0"])[:5]
        name = name.lstrip("/")
        if oom == "true":
            killed = True
            emit("FAIL", f"container {name} was killed: out of memory (exit {code}, OOMKilled)",
                 f"stop your other Docker stacks, give Docker more memory ({fix_mem}), then docker compose up -d")
        elif status != "running" and code == "137":
            killed = True
            emit("WARN", f"container {name} was killed (exit 137)",
                 "out of memory, or stopped by force: stop your other Docker stacks, then docker compose up -d")
        elif restarts.isdigit() and int(restarts) > 0:
            emit("WARN", f"container {name} restarted {restarts} time(s)", "docker compose logs: often out of memory")
    if not killed:
        emit("OK", f"no container of this lab killed for lack of memory ({len(mine)} checked)", "")
    return killed


print(f"{B}Kafka lab: setup check{E}")
# 1. Python
v = sys.version_info
if not line(v >= (3, 10), f"Python {sys.version.split()[0]}",
            "3.10 or newer needed: delete .venv and create it again with a newer Python (Setup step 1)"):
    sys.exit(f"{R}Not ready.{E} Fix the Python first.")
in_venv = sys.prefix != getattr(sys, "base_prefix", sys.prefix)
line(in_venv, "running inside a virtual environment" if in_venv else "not inside a virtual environment",
     "source .venv/bin/activate   (Windows: in WSL 2), Setup step 1")

# 2. Kafka client
try:
    import confluent_kafka
    from confluent_kafka import Consumer, Producer
    from confluent_kafka.admin import AdminClient, NewTopic
    line(True, f"confluent-kafka {confluent_kafka.version()} (librdkafka {confluent_kafka.libversion()[0]})")
except ImportError:
    line(False, "confluent-kafka is not installed in this Python", "pip install -r requirements.txt (Setup step 2)")
    sys.exit(f"{R}Not ready.{E}")

# 3. Docker and the broker
container = os.environ.get("KAFKA_CONTAINER", "kafka")
killed = False
bootstrap = os.environ.get("BOOTSTRAP", "127.0.0.1:9092")
if shutil.which("docker"):
    r = subprocess.run(["docker", "ps", "--filter", f"name=^{container}$", "--format", "{{.Status}}"],
                       capture_output=True, text=True)
    if r.returncode:
        line(False, "Docker does not answer", "start Docker Desktop (or the Docker service), then try again")
    else:
        status = r.stdout.strip()
        # memory first: Docker's total, other running containers, a broker killed by an out-of-memory (exit 137);
        # a killed broker has its own FAIL/WARN line, so it is not reported as "not started" below
        killed = check_docker_memory(["docker", "compose"], HERE.parent, emit, min_gb=2,
                                     need="the broker needs about 1 GB")
        if status or not killed:
            line(bool(status), f"container {container}: {status}" if status else f"container {container} is not running",
                 "docker compose up -d   (from this folder; first time: pulls apache/kafka:4.4.0, about 400 MB), Setup step 3")
else:
    line(False, "docker command not found", "install Docker Desktop (or Docker Engine + Compose), Setup prerequisites")

admin = AdminClient({"bootstrap.servers": bootstrap, "log_level": 0})
try:
    admin.list_topics(timeout=8)
    broker = line(True, f"broker answers at {bootstrap}")
except Exception as e:  # noqa: BLE001
    broker = line(False, f"no broker at {bootstrap}" + (": the broker was killed (see above)" if killed
                                                        else ": not started yet"),
                  "docker compose up -d, wait 10 s, run this check again (Setup step 3)")

# 4. Round trip
if broker:
    topic = "setup-check-" + uuid.uuid4().hex[:6]
    try:
        admin.create_topics([NewTopic(topic, 1, 1)])[topic].result()
        p = Producer({"bootstrap.servers": bootstrap})
        p.produce(topic, value=b"hello")
        p.flush(10)
        c = Consumer({"bootstrap.servers": bootstrap, "group.id": topic, "auto.offset.reset": "earliest"})
        c.subscribe([topic])
        got, t0 = None, time.time()
        while got is None and time.time() - t0 < 20:
            m = c.poll(1.0)
            if m is not None and not m.error():
                got = m.value()
        c.close()
        line(got == b"hello", "produce + consume round trip" + ("" if got else ": nothing read in 20 s"),
             "the broker is up but does not answer clients: docker compose down, then docker compose up -d")
    except Exception as e:  # noqa: BLE001 - one ✗ line and the verdict, never a stack trace
        line(False, f"produce + consume round trip: {type(e).__name__}: {str(e)[:120]}",
             "the broker is up but refuses clients: docker compose down, then docker compose up -d")
    finally:
        try:
            admin.delete_topics([topic])
            admin.delete_consumer_groups([topic])
        except Exception:  # noqa: BLE001
            pass

# 5. Dataset
data = Path(os.environ.get("VELIB_DATA", HERE / "data"))
n = len(list((data / "raw" / "stationfeed").rglob("*.json"))) if (data / "raw").exists() else 0
zips = [z for z in (HERE / "velib-lab-data.zip", HERE.parent.parent / "pyspark-lab" / "dataset" / "velib-lab-data.zip")
        if z.exists()]
fix = (f"python -m zipfile -e {os.path.relpath(zips[0], Path.cwd())} {os.path.relpath(data, Path.cwd())}"
       if zips else "velib-lab-data.zip not found next to this file: ask the teacher") + "   (Setup step 4)"
line(n == 573, f"dataset: {n} JSON files in {os.path.relpath(data, Path.cwd())}/raw" if n else "dataset not unzipped yet",
     fix if n != 573 else "")

print()
if problems:
    print(f"{R}{B}Not ready yet{E}: {len(problems)} problem(s) above. Fix them in order, then run python check_env.py again.")
    sys.exit(1)
print(f"{G}{B}READY{E} for the Kafka lab. Next: exercise 0 in README.md.")
