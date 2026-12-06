"""Pre-class setup check of the lakehouse lab: prints READY, or the list of what is missing.

Students run it at home before the first session (pre-class setup e-mail, Telecom 04/01/2027, TODO #339),
on the HOST, from the lab folder, after `docker compose up -d --build`:
    python3 tools/check_setup.py              (Python 3.9 or newer, standard library only)
    python3 tools/check_setup.py --project lh-w39-lake   (if the stack runs under another compose project name)
It checks: Docker engine, Compose v2, memory given to Docker (>= 4 GB), free disk (>= 2 GB left after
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
MIN_DOCKER_MEM_GB = 4.0   # peak measured 2026-11-27: lab 1.26 GiB + S3 0.75 GiB + catalog 0.25 GiB, plus headroom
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


print("== Lakehouse lab: pre-class setup check ==")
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
    report(mem_gb >= MIN_DOCKER_MEM_GB, f"memory available to Docker: {mem_gb:.1f} GB (need {MIN_DOCKER_MEM_GB:.0f} GB)",
           "Docker Desktop > Settings > Resources > Memory (or .wslconfig on Windows); or use GitHub Codespaces")
else:
    report(False, "memory available to Docker: unknown", "start Docker first")

free_gb = shutil.disk_usage(ROOT).free / 1024 ** 3
report(free_gb >= MIN_FREE_DISK_GB, f"free disk: {free_gb:.1f} GB (need {MIN_FREE_DISK_GB:.0f} GB after the build)",
       "free some space (the images themselves take about 1.5 GB)")

project = PROJECT_ARGS[PROJECT_ARGS.index("--project") + 1] if "--project" in PROJECT_ARGS else None
rc, out = run(["docker", "compose"] + (["-p", project] if project else []) + ["ps", "-a", "-q"])
if docker_ok and rc == 0 and not out.strip():
    # No container of the lab at all: the normal state BEFORE the setup. One clear line, not a list of failures.
    print("\nThe lab is not started yet: this is normal before the setup. Follow the Setup section of "
          "student/LAB.md (`docker compose up -d --build`), then run check_env.py (or this script) again.")
    if missing:
        print("Fix these first:")
        for m in missing:
            print(f"  - {m}")
    sys.exit(1)

if docker_ok:
    for image in IMAGES:
        rc, _ = run(["docker", "image", "inspect", image])
        report(rc == 0, f"image {image} present", "run `docker compose up -d --build` in the lab folder")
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
    print("Still stuck? E-mail Thibaut with this whole output (before the deadline of the setup e-mail if you are setting up at home).")
    sys.exit(1)
print("\nREADY")
