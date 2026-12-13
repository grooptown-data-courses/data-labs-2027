#!/usr/bin/env python3
"""Pre-flight check for the Cassandra demo 2027 (standard library only, Python 3.8+).

    python3 check_env.py              # before `docker compose up -d`: Docker, memory, port, image
    python3 check_env.py --cluster    # after: waits until the 3 nodes are UN, then checks the data

Options:
    --prefix cassdemo     container name prefix (CASS_PREFIX in docker-compose.yml)
    --port 9042           host CQL port (CQL_PORT in docker-compose.yml)
    --wait 300            seconds to wait for the cluster with --cluster
Exit code 0 = ready, 1 = something blocks the demo (each failure line says what to do).
"""
import argparse
import os
import re
import shutil
import socket
import subprocess
import sys
import time

IMAGE = "cassandra:5.0.9"
MIN_DOCKER_MEM_GB = 6.0      # 3 nodes x ~1-1.1 GB measured + Docker overhead + margin
OK, WARN, FAIL = "[ OK ]", "[WARN]", "[FAIL]"
failures = 0


def report(status, msg):
    global failures
    if status == FAIL:
        failures += 1
    print(f"{status} {msg}")


def run(cmd, timeout=60):
    """Run a command, return (exit code, stdout+stderr)."""
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        return p.returncode, (p.stdout + p.stderr).strip()
    except FileNotFoundError:
        return 127, f"{cmd[0]}: not found"
    except subprocess.TimeoutExpired:
        return 124, f"timeout after {timeout}s: {' '.join(cmd)}"


def check_docker():
    if not shutil.which("docker"):
        report(FAIL, "docker not found: install Docker Desktop (macOS/Windows) or Docker Engine (Linux)")
        return False
    rc, out = run(["docker", "info", "--format", "{{.ServerVersion}}|{{.MemTotal}}|{{.NCPU}}"])
    if rc != 0:
        report(FAIL, "the Docker daemon does not answer: start Docker Desktop / the docker service\n       " + out[-200:])
        return False
    version, mem, ncpu = out.splitlines()[-1].split("|")
    report(OK, f"Docker engine {version}, {ncpu} CPUs")
    mem_gb = int(mem) / 1024 ** 3
    if mem_gb < MIN_DOCKER_MEM_GB - 0.3:
        report(WARN if mem_gb >= 4 else FAIL,
               f"Docker has {mem_gb:.1f} GB of memory; give it >= {MIN_DOCKER_MEM_GB:.0f} GB "
               "(Docker Desktop > Settings > Resources > Memory). Each node uses ~1 GB.")
    else:
        report(OK, f"Docker memory {mem_gb:.1f} GB (>= {MIN_DOCKER_MEM_GB:.0f} GB)")
    rc, out = run(["docker", "compose", "version", "--short"])
    report(OK if rc == 0 else FAIL,
           f"docker compose {out}" if rc == 0 else "'docker compose' (v2) is missing: update Docker")
    prefix = os.environ.get("CASS_PREFIX", "cassdemo")
    if "--prefix" in sys.argv[1:-1]:
        prefix = sys.argv[sys.argv.index("--prefix") + 1]
    rc, out = run(["docker", "ps", "-a", "--filter", f"name=^{prefix}-", "--format", "{{.Names}}"])
    offer_to_stop_others(out.split() if rc == 0 else [],
                         lambda lvl, what, hint: report({"OK": OK, "WARN": WARN}.get(lvl, FAIL),
                                                        what + (f" -> {hint}" if hint else "")), MIN_DOCKER_MEM_GB)
    return True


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


def check_port(port, prefix):
    rc, out = run(["docker", "ps", "--filter", f"name=^{prefix}-n1$", "--format", "{{.Names}}"])
    if rc == 0 and out.strip():
        report(OK, f"port {port}: used by our own container {out.strip()}")
        return
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.bind(("127.0.0.1", port))
        report(OK, f"port 127.0.0.1:{port} is free")
    except OSError:
        report(FAIL, f"port 127.0.0.1:{port} is already used: stop the other Cassandra, or run "
                     f"CQL_PORT=19042 docker compose up -d  (and --port 19042 here)")
    finally:
        s.close()


def check_image():
    rc, _ = run(["docker", "image", "inspect", IMAGE])
    if rc == 0:
        report(OK, f"image {IMAGE} is present")
    else:
        report(WARN, f"image {IMAGE} not pulled yet: run "
                     f"'docker pull {IMAGE}' before class, on a good network")
    rc, out = run(["docker", "system", "df", "--format", "{{.Type}} {{.Size}}"])
    if rc == 0:
        print("       Docker disk usage: " + "; ".join(out.splitlines()))
        print("       (if a pull fails with 'no space left on device': docker system prune, or "
              "Docker Desktop > Resources > Disk)")


def check_cluster(prefix, wait):
    deadline = time.time() + wait
    names = [f"{prefix}-n{i}" for i in (1, 2, 3)]
    rc, out = run(["docker", "ps", "--format", "{{.Names}}"])
    missing = [n for n in names if n not in out.split()]
    if missing:
        report(FAIL, f"containers not running: {', '.join(missing)} -> docker compose up -d")
        return
    up = 0
    while True:
        rc, out = run(["docker", "exec", names[0], "nodetool", "status"], timeout=60)
        up = len(re.findall(r"^UN\s", out, flags=re.M)) if rc == 0 else 0
        if up == 3 or time.time() > deadline:
            break
        print(f"       ... {up}/3 nodes UN, waiting (nodes start one after the other, ~40-60 s each)")
        time.sleep(10)
    if up == 3:
        report(OK, "3 nodes Up/Normal (nodetool status)")
    else:
        report(FAIL, f"only {up}/3 nodes UN after {wait}s: docker compose ps; docker logs {names[-1]} | tail")
        return
    rc, out = run(["docker", "exec", names[0], "cqlsh", "-e",
                   "SELECT count(*) FROM velib.stations; SELECT count(*) FROM velib.station_latest;"])
    counts = re.findall(r"^\s*(\d+)\s*$", out, flags=re.M)
    if rc == 0 and counts[:2] == ["198", "200"]:
        report(OK, "data loaded: velib.stations = 198 rows, velib.station_latest = 200 rows")
    elif "velib" in out and ("does not exist" in out or "unconfigured" in out.lower()):
        report(WARN, "keyspace velib not created yet: run steps 1 and 2 (cql/01_schema.cql, cql/02_load.cql)")
    else:
        report(WARN, f"unexpected counts {counts[:2]} (expected 198 and 200): re-run step 2. {out[-160:]}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--cluster", action="store_true", help="check the running cluster")
    ap.add_argument("--prefix", default=os.environ.get("CASS_PREFIX", "cassdemo"))
    ap.add_argument("--port", type=int, default=int(os.environ.get("CQL_PORT", "9042")))
    ap.add_argument("--wait", type=int, default=300)
    ap.add_argument("--yes", action="store_true", help="stop the other running containers without asking")
    args = ap.parse_args()

    print(f"Cassandra demo 2027 - environment check ({sys.platform}, Python {sys.version.split()[0]})")
    if check_docker():
        if args.cluster:
            check_cluster(args.prefix, args.wait)
        else:
            check_port(args.port, args.prefix)
            check_image()
    print("READY" if failures == 0 else f"{failures} blocking problem(s): fix them and run again")
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
