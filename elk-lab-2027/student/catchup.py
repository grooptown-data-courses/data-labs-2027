"""Catch up: build on your cluster what Episode N needs, so you can start it even if an earlier episode
is not finished (or went wrong).

    python student/catchup.py 2     # Episode 1 state: velib-stations (mapping + 1 526 stations)
    python student/catchup.py 4     # + Episode 3 state: velib-station-ref, enrich policy, pipeline, ILM, template,
                                    #   data stream velib-status (111 600 documents)   [also for Episode 5]
    python student/catchup.py 6     # + Episode 4 state (velib-station-lookup) + Episode 5 (shipped dashboard)

Only the episodes whose checks FAIL are rebuilt (python student/check.py tells you which); an episode that
is already right is left alone. Before replacing anything that exists, the script lists it and asks
[y/N] (set LH_CATCHUP=yes to answer yes in a script). It never touches the tickets index of Episode 6
or anything of the advanced lab. The reference requests it sends are in student/catchup/*.es.
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
LAB = HERE.parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(LAB / "tools"))
import check  # noqa: E402
import devtools  # noqa: E402

# episode -> (catch-up file, check ids that must pass, objects it replaces)
EPISODES = {
    1: ("ep1.es", ["1.3a", "1.3b", "1.3c", "1.5"], ["index velib-stations"]),
    3: ("ep3.es", ["3.1", "3.2", "3.3a", "3.3b", "3.3c", "3.5", "3.6", "3.7a", "3.7b"],
        ["index velib-station-ref", "enrich policy velib-station-ref-policy", "pipeline velib-status-clean",
         "ILM policy velib-status-ilm", "index template velib-status",
         "data stream velib-status (or a plain index velib-status auto-created by an early load)"]),
    4: ("ep4.es", ["4.5c-index"], ["index velib-station-lookup"]),
    5: (None, ["5.2"], ["the shipped dashboard (saved objects, overwritten by the import)"]),
}
NEEDS = {2: [1], 3: [1], 4: [1, 3], 5: [1, 3, 4], 6: [1, 3, 4, 5]}


def broken(c, ep) -> list[str]:
    out = []
    for sid in EPISODES[ep][1]:
        problem = check.CLUSTER_STEPS[sid][2](c)
        if problem:
            out.append(f"{sid}: {problem}")
    return out


def replay(name: str) -> bool:
    s = devtools.labenv.settings()
    chunk: list[str] = []

    def flush() -> bool:
        if not any(l.strip() for l in chunk):
            return True
        for req in devtools.parse("\n".join(chunk)):
            status, out = devtools.send(s, req)
            ok = status in req["expect"] if req["expect"] else 200 <= status < 300
            print(f"    {req['method']} {req['path']} -> HTTP {status}" + ("" if ok else f"  UNEXPECTED: {out[:200]}"))
            if not ok:
                return False
        chunk.clear()
        return True

    for line in (HERE / "catchup" / name).read_text(encoding="utf-8").splitlines():
        if line.startswith("# -> now run:"):
            if not flush():
                return False
            args = line.split("now run:", 1)[1].split()[1:]   # drop "python"
            print(f"    python {' '.join(args)}")
            r = subprocess.run([sys.executable, "-I", *args], cwd=LAB, capture_output=True, text=True)
            print("      " + (r.stdout.strip().splitlines() or [""])[-1])
            if r.returncode:
                print(r.stderr[-800:])
                return False
        else:
            chunk.append(line)
    return flush()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("episode", type=int, choices=sorted(NEEDS), help="the episode you want to start")
    ap.add_argument("--yes", action="store_true", help="replace without asking")
    a = ap.parse_args()
    c = check.Cluster()
    todo = []
    for ep in NEEDS[a.episode]:
        probs = broken(c, ep)
        print(f"Episode {ep}: " + ("OK, kept as it is" if not probs else "not finished: " + probs[0]))
        if probs:
            todo.append(ep)
        if ep == 3 and any(p.startswith(("3.6", "3.7a", "3.7b")) for p in probs) \
                and not any(p.startswith(("3.1", "3.2", "3.3")) for p in probs):
            print("  Your pipeline is right; only the loaded data is wrong. To keep your own work instead of the "
                  "catch-up:\n"
                  "    - 'plain index' message: in the Console DELETE velib-status, then python student/load_data.py "
                  "status\n"
                  "    - documents not cleaned (pipeline fixed after the load): DELETE _data_stream/velib-status, then "
                  "python student/load_data.py status (a second load alone changes nothing: every document is a "
                  "duplicate, 409)")
    if not todo:
        print(f"Nothing to do: you can start Episode {a.episode}.")
        return 0
    replaced = [o for ep in todo for o in EPISODES[ep][2]]
    print("\nThe catch-up will (re)create, with the reference solution:\n  - " + "\n  - ".join(replaced))
    print("  Your own version of these objects (if any) is deleted. Nothing else is touched.")
    answer = "y" if a.yes else os.environ.get("LH_CATCHUP", "").strip().lower()
    if not answer:
        try:
            answer = input("Go? [y/N] ").strip().lower()
        except EOFError:
            answer = "n"
    if answer not in ("y", "yes"):
        print("Nothing changed.")
        return 1
    for ep in todo:
        print(f"\nEpisode {ep}:")
        if ep == 5:
            r = subprocess.run([sys.executable, "-I", "tools/kibana_dashboard.py", "import"], cwd=LAB,
                               capture_output=True, text=True)
            print("    " + (r.stdout.strip().splitlines() or [r.stderr.strip()])[-1])
            ok = r.returncode == 0
        else:
            ok = replay(EPISODES[ep][0])
        if not ok:
            print(f"\nThe catch-up of Episode {ep} stopped: read the line above, or ask the teacher.")
            return 1
    print(f"\nReady: you can start Episode {a.episode}. Check: python student/check.py "
          + " ".join(str(e) for e in NEEDS[a.episode]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
