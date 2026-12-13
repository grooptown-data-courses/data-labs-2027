"""Setup check of the lakehouse lab: prints READY, or the list of what is missing.

Students run it on the HOST, from the lab folder, once the containers are up (at home, before the first session,
after `docker compose up -d --build`; the e-mail sent two days before the session gives the commands; work-176):
    python3 tools/check_setup.py              (Python 3.9 or newer, standard library only)
    python3 tools/check_setup.py --project lh-w39-lake   (if the stack runs under another compose project name)
    python3 tools/check_setup.py --yes        (stop the other running Docker containers without asking)
It checks: Docker engine, Compose v2, memory given to Docker (>= 3.7 GiB, i.e. a 4 GB setting; 5 GB advised), free disk (>= 2 GB left after
the build), the 3 images of the lab present locally; then it runs tools/check_env.py (services, ports,
S3, Iceberg catalog, DuckDB, Spark + Iceberg) and prints READY only if everything passes.
Exit code 0 = READY, 1 = something is missing.
"""
import json
import os
import shutil
import subprocess
import sys

# Runs on the laptop with the standard library only: Python 3.9 or newer (the stock macOS python3 is 3.9).
if sys.version_info < (3, 9):
    sys.exit(f"Python {sys.version_info.major}.{sys.version_info.minor} is too old for this check: Python 3.9 or newer "
             "is needed on the laptop (macOS: the stock /usr/bin/python3 is fine; Windows: the python3 of the Ubuntu "
             "WSL 2 terminal; Linux: the system python3). The lab scripts themselves run inside the container.")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PROJECT_ARGS = sys.argv[1:]
MIN_DOCKER_MEM_GB = 3.7   # peak measured 2026-11-27: lab 1.26 GiB + S3 0.75 GiB + catalog 0.25 GiB, plus headroom.
# A "4 GB" Docker Desktop setting shows about 3.8 GiB in `docker info` (the VM keeps a little), so 3.7 accepts it
# (same -0.3 tolerance as communications-2027/tools/check_laptop.py); the hint asks for 5 GB to leave a margin.
MIN_FREE_DISK_GB = 2.0    # left free after the images are built (the lab writes a few hundred MB of tables)
IMAGES = ["chrislusf/seaweedfs:4.55", "apache/iceberg-rest-fixture:1.10.1", "lh-lakehouse-lab:2027.1"]
missing = []


def report(passed, what, fix=""):
    print(f"[{'OK' if passed else 'MISSING'}] {what}")
    if not passed:
        missing.append(f"{what}: {fix}" if fix else what)


def run(cmd, timeout=60):
    try:
        p = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=timeout)
        return p.returncode, (p.stdout + p.stderr).strip()
    except FileNotFoundError:
        return 127, f"{cmd[0]}: command not found"
    except subprocess.TimeoutExpired:
        return 124, "timed out"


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


print("== Lakehouse lab: setup check ==")
rc, out = run(["docker", "info", "--format", "{{json .}}"])
info = {}
if rc == 0:
    try:
        info = json.loads(out.splitlines()[-1])
    except (json.JSONDecodeError, IndexError):
        info = {}
docker_ok = rc == 0 and bool(info)
report(docker_ok, f"Docker engine running{' (' + info.get('ServerVersion', '?') + ')' if docker_ok else ''}",
       "install Docker Desktop (macOS, Windows + WSL 2) or Docker Engine (Linux), then start it")

rc, out = run(["docker", "compose", "version", "--short"])
report(rc == 0, f"Docker Compose v2{' (' + out + ')' if rc == 0 else ''}",
       "Docker Desktop includes it; on Linux install the docker-compose-plugin package")

if docker_ok:
    mem_gb = info.get("MemTotal", 0) / 1024 ** 3
    report(mem_gb >= MIN_DOCKER_MEM_GB, f"memory available to Docker: {mem_gb:.1f} GB (need 4 GB)",
           "set 5 GB in Docker Desktop > Settings > Resources > Memory (Windows WSL 2: `memory=5GB` under [wsl2] "
           "in %UserProfile%\\.wslconfig, then `wsl --shutdown`); or use GitHub Codespaces")
else:
    report(False, "memory available to Docker: unknown", "start Docker first")

free_gb = shutil.disk_usage(ROOT).free / 1024 ** 3
report(free_gb >= MIN_FREE_DISK_GB, f"free disk: {free_gb:.1f} GB (need {MIN_FREE_DISK_GB:.0f} GB after the build)",
       "free some space (the images themselves take about 1.5 GB)")

project = PROJECT_ARGS[PROJECT_ARGS.index("--project") + 1] if "--project" in PROJECT_ARGS else None
rc, out = run(["docker", "compose"] + (["-p", project] if project else []) + ["ps", "-a", "-q"])
if docker_ok and rc == 0 and not out.strip():
    # No container of the lab at all: the normal state BEFORE the setup. One clear line, not a list of failures.
    # Other stacks would share Docker's memory with the build and the lab: list them, offer to stop them (work-182).
    # Once the lab runs, tools/check_env.py (called below) makes the same offer.
    offer_to_stop_others([project or ""], lambda lvl, what, hint: print(
        f"[{'OK' if lvl == 'OK' else 'WARN'}] {what}" + (f"\n      -> {hint}" if hint else "")), MIN_DOCKER_MEM_GB)
    print("\nThe lab is not started yet: this is normal before the setup. Follow the Setup section of "
          "student/LAB.md (`docker compose up -d --build`, about 1.5 GB the first time: use your home network), "
          "then run this script again.")
    if missing:
        print("Fix these first:")
        for m in missing:
            print(f"  - {m}")
    sys.exit(1)

if docker_ok:
    for image in IMAGES:
        rc, _ = run(["docker", "image", "inspect", image])
        report(rc == 0, f"image {image} present", "`docker compose up -d --build` in the lab folder "
               "(about 1.5 GB the first time)")
else:
    report(False, "lab images present: unknown", "start Docker, then `docker compose up -d --build`")

if not missing:
    print("\n== Running stack (tools/check_env.py) ==", flush=True)
    rc = subprocess.run([sys.executable, os.path.join(ROOT, "tools", "check_env.py")] + PROJECT_ARGS, cwd=ROOT).returncode
    if rc != 0:
        missing.append("the running stack: read the FAIL lines above (if a service is not running: `docker compose up -d`)")

if missing:
    print("\nNOT READY. Missing:")
    for m in missing:
        print(f"  - {m}")
    print("Still stuck? In class: raise your hand or work with a READY neighbour; later: e-mail Thibaut with this whole output.")
    sys.exit(1)
print("\nREADY")
