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
    return True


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
