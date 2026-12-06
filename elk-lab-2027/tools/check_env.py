"""Check that your machine is ready for the ELK lab 2027. Run it BEFORE the session, and again at the start.

    python tools/check_env.py              # ISEP lab (episodes 1-6)
    python tools/check_env.py --advanced   # + what the advanced lab needs (trial licence, ML memory, Agent Builder)
    python tools/check_env.py --python     # SETUP step 1: only the Python version (run it BEFORE pip install)

Works with the local Docker Compose stack (reads compose/.env) or Elastic Cloud (ES_URL, KIBANA_URL,
ES_API_KEY). Prints OK / WARN / FAIL lines and exits 1 if anything FAILs. Never prints a secret.
"""
from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
import urllib.error
import urllib.request
from pathlib import Path

LAB = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(LAB / "student"))
# labenv is imported in main(), AFTER the Python check: it stops on Python < 3.10.

FAILS: list[str] = []


def line(status: str, what: str, detail: str = "") -> None:
    print(f"[{status:<4}] {what}" + (f": {detail}" if detail else ""))
    if status == "FAIL":
        FAILS.append(what)


def get(url: str, headers: dict) -> tuple[int, dict | str]:
    req = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            body = r.read().decode()
            try:
                return r.status, json.loads(body)
            except json.JSONDecodeError:
                return r.status, body
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()[:300]
    except (urllib.error.URLError, OSError) as e:
        return 0, str(e)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--advanced", action="store_true")
    p.add_argument("--python", action="store_true", help="only check the Python version (SETUP step 1)")
    a = p.parse_args()

    # 1. Python and client
    v = sys.version_info
    line("OK" if v >= (3, 10) else "FAIL", "Python >= 3.10", f"{v.major}.{v.minor}.{v.micro}"
         + ("" if v >= (3, 10) else " -> delete .venv, create it again with a newer python (SETUP.md step 1),"
            " e.g. python3.12 -m venv .venv"))
    if a.python:
        print("\nPython OK: now pip install \"elasticsearch>=9.5,<10\" (SETUP.md step 2)" if not FAILS
              else "\nNOT READY: do NOT pip install with this Python (SETUP.md step 1)")
        sys.exit(1 if FAILS else 0)
    try:
        import elasticsearch
        ver = elasticsearch.__versionstr__
        line("OK" if ver.startswith("9.") else "FAIL", "elasticsearch Python client 9.x", ver)
    except ImportError:
        line("FAIL", "elasticsearch Python client 9.x", 'pip install "elasticsearch>=9.5,<10"')

    # 2. Docker (only for the local stack)
    import labenv  # noqa: E402  (here, not at the top: see above)

    try:
        s = labenv.settings()
    except SystemExit:
        line("FAIL", "compose/.env exists", "not started yet: follow SETUP.md Option 1 "
             "(cd compose && python make_env.py && docker compose up -d), or export ES_URL + ES_API_KEY (Option 2)")
        print(f"\nNOT READY: {len(FAILS)} failure(s): " + ", ".join(FAILS))
        sys.exit(1)
    local = "127.0.0.1" in s["es_url"] or "localhost" in s["es_url"]
    if local:
        if shutil.which("docker"):
            try:
                mem = int(subprocess.run(["docker", "info", "--format", "{{.MemTotal}}"], capture_output=True,
                                         text=True, timeout=20).stdout.strip() or 0)
                need = 6 if a.advanced else 5
                gb = mem / 1024 ** 3
                line("OK" if gb >= need else "WARN", f"Docker memory >= {need} GB", f"{gb:.1f} GB"
                     + ("" if gb >= need else " (Docker Desktop > Settings > Resources)"))
            except (subprocess.SubprocessError, ValueError) as e:
                line("WARN", "docker info", str(e)[:120])
        else:
            line("FAIL", "docker on PATH", "install Docker Desktop / Docker Engine (SETUP.md)")
        env_file = Path(labenv.os.environ.get("LAB_ENV_FILE", labenv.DEFAULT_ENV_FILE))
        line("OK" if env_file.exists() else "FAIL", "compose/.env exists", "" if env_file.exists()
             else "cd compose && python make_env.py")

    # 3. Elasticsearch
    h = labenv.auth_header(s)
    st, root = get(s["es_url"] + "/", h)
    if st != 200:
        line("FAIL", f"Elasticsearch at {s['es_url']}", f"HTTP {st} {str(root)[:150]}")
    else:
        ver = root["version"]["number"]
        line("OK" if ver.startswith("9.") else "FAIL", "Elasticsearch 9.x", ver)
        st, hl = get(s["es_url"] + "/_cluster/health", h)
        line("OK" if st == 200 and hl["status"] in ("green", "yellow") else "FAIL", "cluster health",
             hl["status"] if st == 200 else str(st))
        st, lic = get(s["es_url"] + "/_license", h)
        ltype = lic["license"]["type"] if st == 200 else "?"
        if a.advanced:
            ok = ltype in ("trial", "enterprise", "platinum")
            line("OK" if ok else "FAIL", "licence for semantic_text / RRF / local ML", ltype
                 + ("" if ok else " (needs trial: docker compose down -v && up -d resets a local trial)"))
        else:
            line("OK", "licence", ltype)
        if a.advanced:
            st, ml = get(s["es_url"] + "/_ml/info", h)
            if st == 200:
                mb = ml["limits"].get("total_ml_memory", "0mb")
                val = float(mb[:-2]) * (1024 if mb.endswith("gb") else 1) if mb[-2:] in ("mb", "gb") else 0
                line("OK" if val >= 1500 else "WARN", "ML memory for multilingual-e5-small (~1.5 GB)", mb
                     + ("" if val >= 1500 else " (python make_env.py --advanced --force, then down -v / up -d)"))
            else:
                line("WARN", "ML info", f"HTTP {st}")

    # 4. Kibana
    st, ks = get(s["kibana_url"] + "/api/status", h)
    if st == 200 and isinstance(ks, dict):
        line("OK", f"Kibana at {s['kibana_url']}", f"{ks['version']['number']} {ks['status']['overall']['level']}")
        if a.advanced:
            st2, _ = get(s["kibana_url"] + "/api/agent_builder/tools", {**h, "kbn-xsrf": "x"})
            line("OK" if st2 == 200 else "WARN", "Agent Builder API", f"HTTP {st2}")
    else:
        line("FAIL", f"Kibana at {s['kibana_url']}", f"HTTP {st} (Kibana takes 1-2 min to start)")

    # 5. Data
    zips = [LAB / "data" / "velib-lab-data.zip", LAB.parent / "pyspark-lab" / "dataset" / "velib-lab-data.zip"]
    found = next((z for z in zips if z.exists()), None)
    line("OK" if found else "FAIL", "velib-lab-data.zip", str(found.relative_to(LAB.parent)) if found
         else "copy it to data/ (see SETUP.md)")
    for f in ("station_information_2026-11-23.json", "tickets.json", "judgments.json"):
        line("OK" if (LAB / "data" / f).exists() else "FAIL", f"data/{f}")

    kb = s["kibana_url"].replace("127.0.0.1", "localhost")
    print(f"\nYour links: Kibana {kb} (user elastic, password in compose/.env) · Dev Tools {kb}/app/dev_tools#/console"
          f" · Discover {kb}/app/discover")
    print("\nREADY" if not FAILS else f"\nNOT READY: {len(FAILS)} failure(s): " + ", ".join(FAILS))
    sys.exit(1 if FAILS else 0)


if __name__ == "__main__":
    main()
