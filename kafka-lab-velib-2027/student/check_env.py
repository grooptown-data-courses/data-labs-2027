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


def codespace_hint(indent="      "):
    """#1477 (fix-900): a GitHub Codespace made with the default configuration of the student repository has the
    tools but no lab venv. Print the commands that set this lab up (.devcontainer/setup_lab.sh). Silent elsewhere."""
    if os.environ.get("CODESPACES") != "true" or sys.prefix != getattr(sys, "base_prefix", sys.prefix):
        return
    for lab in Path(__file__).resolve().parents:
        if (lab.parent / ".devcontainer" / "setup_lab.sh").is_file():
            print(indent + "In this codespace, set the lab up with these commands, then run this check again:")
            print(indent + "  cd " + str(lab.parent))
            print(indent + "  bash .devcontainer/setup_lab.sh " + lab.name)
            print(indent + "  (then the cd and source lines it prints)")
            return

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
    offer_to_stop_others(mine, emit, min_gb or 0)  # other stacks: list + "Stop these N other containers? [y/N]"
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


LAB_PROJECT = "kafka-lab"  # `name:` of docker-compose.yml: the same project from the lab folder or from student/


def kafka_container(name):
    """The container called `name`, whatever Compose project made it: (state, status, project, image) or None.

    Only one container on the laptop can be called "kafka": a broker made from another folder, an older copy of
    the lab (Compose project kafka-lab-velib-2027) or another stack blocks `docker compose up -d` with
    'container name "/kafka" is already in use' (#1135). Same function in the Structured Streaming lab check.
    """
    try:
        p = subprocess.run(["docker", "ps", "-a", "--filter", f"name=^{name}$", "--format",
                            '{{.State}}\t{{.Status}}\t{{.Label "com.docker.compose.project"}}\t{{.Image}}'],
                           capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.SubprocessError):
        return None
    rows = [r.split("\t") for r in p.stdout.strip().splitlines()] if p.returncode == 0 else []
    return tuple((rows[0] + ["", "", "", ""])[:4]) if rows else None


def kafka_container_advice(name, project, refill="python catchup.py N refills yours"):
    """(level, what, fix) for the container `name` of the Compose project `project`: OK / WARN / FAIL.

    refill: how the student gets the lab topics back in a new broker volume (the only lab-specific words)."""
    found = kafka_container(name)
    if not found:
        return ("FAIL", f"container {name} does not exist yet",
                "docker compose up -d   (from the lab folder or from student/: same Compose project "
                f"{project}; first time: pulls apache/kafka:4.4.0, about 400 MB), Setup step 3")
    state, status, other, image = found
    ours = other == project
    kafka_image = image.startswith("apache/kafka")
    where = f"Compose project {other}" if other else "no Compose project (docker run)"
    if state == "running":
        if ours:
            return "OK", f"container {name}: {status}", ""
        return ("WARN" if kafka_image else "FAIL",
                f"container {name} runs ({image}), but it was made by {where}, not by this lab ({project})",
                (f"it is an older copy of the broker: it works, but `docker compose down/up` here do not see it. "
                 f"Once: docker rm -f {name}, then docker compose up -d (its old topics stay in its own volume; "
                 f"{refill})") if kafka_image else
                (f"another stack holds the name {name}: docker stop {name} && docker rename {name} {name}-other "
                 f"(nothing deleted), then docker compose up -d"))
    if ours:
        return ("FAIL", f"container {name} exists but is stopped ({status})",
                f"docker start {name}   (or docker compose up -d; your topics are kept)")
    return ("FAIL", f"a stopped container {name} made by {where} ({image}) blocks the name: docker compose up -d "
                    f"would fail with 'container name \"/{name}\" is already in use'",
            (f"docker rm {name}   (the stopped old broker only; its volume and topics stay), then docker compose up -d"
             if kafka_image else
             f"docker rename {name} {name}-other   (nothing deleted), then docker compose up -d"))


def broker_container_line(name):
    level, what, fix = kafka_container_advice(name, os.environ.get("COMPOSE_PROJECT_NAME") or LAB_PROJECT)
    emit(level, what, fix)


print(f"{B}Kafka lab: setup check{E}")
# 1. Python
v = sys.version_info
if not line(v >= (3, 10), f"Python {sys.version.split()[0]}",
            "3.10 or newer needed: delete .venv and create it again with a newer Python (Setup step 1)"):
    sys.exit(f"{R}Not ready.{E} Fix the Python first.")
in_venv = sys.prefix != getattr(sys, "base_prefix", sys.prefix)
line(in_venv, "running inside a virtual environment" if in_venv else "not inside a virtual environment",
     "source .venv/bin/activate   (Windows: in WSL 2), Setup step 1")
codespace_hint()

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
            broker_container_line(container)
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
