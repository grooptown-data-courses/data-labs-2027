"""Run this FIRST:  python check_env.py   (about 20 seconds; it tells you what is missing and how to fix it).
Docker route:      docker compose run --rm --service-ports lab python check_env.py
Order of the checks: Python, pyspark, Java (BEFORE Spark starts), dataset, then a real Spark start in a separate
process, so that a Java problem gives you one clear line here, never a Java stack trace."""
import os
import platform
import re
import shutil
import subprocess
import sys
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

from find_java import active_java, export_line, find_jdk, install_hint

HERE = Path(__file__).resolve().parent
ok = True


def report(label, good, detail="", fix=""):
    global ok
    ok = ok and good
    print(("  OK   " if good else "  FAIL ") + label + (f"  ({detail})" if detail else ""))
    if fix and not good:
        for line in fix.splitlines():
            print("         " + line)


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


print("Checking your machine for the PySpark lab...")
if os.environ.get("LAB_DOCKER"):
    print("  Docker route: you are inside the lab container (Python, Java and PySpark come with the image).")
print(f"  Python: {sys.executable}")

# 1. Python + pyspark
need_py, pyspark = (3, 9), None
try:
    import pyspark
    from importlib.metadata import metadata
    need = (metadata("pyspark")["Requires-Python"] or ">=3.9").replace(">=", "").split(",")[0]
    need_py = tuple(int(x) for x in need.split(".")[:2])
    report(f"Python {need} or newer (needed by pyspark {pyspark.__version__})", sys.version_info[:2] >= need_py,
           platform.python_version(), "delete .venv and recreate it with python3.12 (LAB.md Setup), or use Docker")
    report("pyspark is installed", True, pyspark.__version__)
except ImportError:
    in_venv = sys.prefix != getattr(sys, "base_prefix", sys.prefix)
    report("pyspark is installed", False, "not started yet" if not in_venv else "not in this venv",
           "follow the Setup section of LAB.md (Docker route, or venv + pip install -r requirements.txt)"
           if not in_venv else "run: python -m pip install -r requirements.txt")
    codespace_hint()
py_ok = sys.version_info[:2] >= need_py

# 2. Java, checked BEFORE any Spark start
need_java = 17 if pyspark is None or int(pyspark.__version__.split(".")[0]) >= 4 else 8
java, major, how = active_java()
java_ok = bool(major and major >= need_java)
where = f"$JAVA_HOME = {os.environ.get('JAVA_HOME')}" if how == "JAVA_HOME" else f"{java or 'no java'} on the PATH"
if java_ok:
    report(f"Java {need_java} or newer", True, f"Java {major}, {where}")
else:
    home, v = find_jdk(need_java)
    active = f"active Java is {major}: " if major else ("JAVA_HOME points to no java: " if how == "JAVA_HOME" else "")
    if home:
        fix = (f"Java {v} is already installed: copy this line into this terminal, then run check_env.py again:\n"
               f"    {export_line(home)}\n"
               f"(The lab scripts also switch to it by themselves; the line makes it permanent for this terminal.)")
    else:
        fix = f"No Java {need_java}+ on this machine. Install one:\n    {install_hint()}\nor use the Docker route."
    report(f"Java {need_java} or newer", False, f"{active}{where}", fix)

# 3. dataset
data_dir = Path(os.environ.get("VELIB_DATA", HERE / "data"))
n_raw = len(list((data_dir / "raw").rglob("*.json"))) if (data_dir / "raw").exists() else 0
unzip = ("docker compose run --rm lab python -m zipfile -e velib-lab-data.zip data" if os.environ.get("LAB_DOCKER")
         else "python -m zipfile -e velib-lab-data.zip data")
report("dataset unzipped in ./data", n_raw == 573, f"{n_raw} JSON files found, expected 573",
       f"put velib-lab-data.zip next to LAB.md, then: {unzip}" if n_raw == 0 else "delete data/ and unzip again")

# 3b. other Docker stacks (work-182): they take memory from Spark (route A: from the lab container)
if os.environ.get("LAB_DOCKER"):
    print("  NOTE other Docker stacks share this container's memory: on your laptop (not here) run `docker ps`, "
          "then `docker stop <names>` for the ones you do not need now")
elif shutil.which("docker") and subprocess.run(["docker", "info"], capture_output=True).returncode == 0:
    def emit_docker(level, what, hint):
        print(("  OK   " if level == "OK" else "  WARN ") + what + (f"  ({hint})" if hint else ""))
    lab = subprocess.run(["docker", "compose", "ps", "-a", "-q"], cwd=HERE, capture_output=True, text=True)
    offer_to_stop_others(lab.stdout.split() if lab.returncode == 0 else [], emit_docker, 0)

# 4. a real Spark start, in a child process (its Java output is captured, never shown raw)
# The probe also WRITES a small Parquet folder and reads it back (work-257): on native Windows, Spark can compute but
# fails to write files without winutils.exe; better to learn it here than in the middle of Part 1.
PROBE = ("import shutil, tempfile\n"
         "from common import get_spark\n"
         "s = get_spark('check-env')\n"
         "print('SUM', s.range(1, 1001).selectExpr('sum(id)').first()[0])\n"
         "print('UI', s.sparkContext.uiWebUrl)\n"
         "d = tempfile.mkdtemp(prefix='lab-check-')\n"
         "try:\n"
         "    s.range(10).write.mode('overwrite').parquet(d + '/probe')\n"
         "    print('PARQUET', s.read.parquet(d + '/probe').count())\n"
         "finally:\n"
         "    s.stop()\n"
         "    shutil.rmtree(d, ignore_errors=True)\n")


def explain(text):
    if "UnsupportedClassVersionError" in text:
        return "Spark found a Java older than 17 (UnsupportedClassVersionError): fix the Java line above"
    if "JAVA_GATEWAY_EXITED" in text or "Java gateway process exited" in text:
        return "Java did not start (JAVA_GATEWAY_EXITED): check the Java line above, or use the Docker route"
    if "NativeIO$Windows" in text or "UnsatisfiedLinkError" in text:
        return "native Windows: Hadoop's hadoop.dll is missing to write files (use Docker, WSL or Codespaces)"
    if "winutils" in text or "HADOOP_HOME" in text:
        return "Windows without winutils: use the Docker route or WSL"
    lines = [ln.strip() for ln in text.splitlines() if re.search(r"Error|Exception", ln)]
    return (lines[-1] if lines else (text.strip().splitlines() or ["no output"])[-1])[:160]


if pyspark and py_ok and java_ok:
    try:
        run = subprocess.run([sys.executable, "-c", PROBE], cwd=HERE, capture_output=True, text=True, timeout=240)
        out = run.stdout + run.stderr
        total = re.search(r"^SUM (\d+)", run.stdout, re.M)
        good = bool(total) and int(total.group(1)) == 500500     # the Parquet line below may fail on its own
        report("Spark starts and computes", bool(good),
               f"sum(1..1000) = {total.group(1)}" if good else explain(out))
        if good:
            written = re.search(r"^PARQUET (\d+)", run.stdout, re.M)
            report("Spark writes and reads Parquet files", bool(written and int(written.group(1)) == 10),
                   "10 rows written and read back" if written else explain(out),
                   "on native Windows: use route A (Docker), WSL or GitHub Codespaces (LAB.md Setup)"
                   if os.name == "nt" else "")
        ui = re.search(r"^UI \S+:(\d+)", run.stdout, re.M)
        if good and ui:
            port = os.environ.get("LAB_UI_PORT", ui.group(1)) if os.environ.get("LAB_DOCKER") else ui.group(1)
            print(f"  Spark UI: http://localhost:{port} while a lab script runs"
                  + (" (Docker: only with --service-ports)" if os.environ.get("LAB_DOCKER") else ""))
    except subprocess.TimeoutExpired:
        report("Spark starts and computes", False, "no answer after 4 minutes: close other apps, or call the teacher")
else:
    print("  SKIP Spark start test (fix the FAIL lines above first)")
    ok = False

print("\nAll good, you can start." if ok else
      "\nSomething is missing: fix the FAIL lines above, then run this script again (or call the teacher).")
sys.exit(0 if ok else 1)
