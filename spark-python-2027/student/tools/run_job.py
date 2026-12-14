"""Runs the Part 2 job for one day with spark-submit (the same command Airflow's BashOperator will run).

    python tools/run_job.py 20261116              (from the student/ folder, venv activated)
    (the Spark UI is on http://localhost:4040 while the job runs)

It only builds and prints this command, then runs it (you can type it yourself):
    spark-submit --master local[4] --driver-memory 2g combine_velib.py data/datalake 20261116
env: LAKE (default data/datalake), SPARK_MASTER (default local[4]), JOB (default combine_velib.py)
"""
import os
import shutil
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent


def spark_submit() -> str:
    """The spark-submit of the PySpark installed in THIS Python (not another Spark found on the PATH)."""
    try:
        import pyspark
    except ImportError:
        sys.exit("pyspark is not installed in this Python: activate the venv (see LAB.md Part 0), "
                 "then: pip install -r requirements.txt")
    name = "spark-submit.cmd" if os.name == "nt" else "spark-submit"
    cand = Path(pyspark.__file__).parent / "bin" / name
    if cand.exists():
        return str(cand)
    home = os.environ.get("SPARK_HOME")   # a pyspark taken from a Spark distribution (the Docker fallback uses pip)
    if home and Path(home, "bin", name).exists():
        return str(Path(home, "bin", name))
    return shutil.which(name) or name


def main() -> int:
    args = sys.argv[1:]
    if len(args) != 1 or not (args[0].isdigit() and len(args[0]) == 8):
        print(__doc__)
        return 2
    day = args[0]
    lake = os.environ.get("LAKE", "data/datalake")
    job = os.environ.get("JOB", "combine_velib.py")
    os.chdir(HERE)
    if not Path(lake, "formatted/velib/StationStatus", day).is_dir():
        print(f"no formatted data for {day} in {lake}: unzip the dataset first (LAB.md Part 0)")
        return 1
    from java_check import need_java   # Spark 4 needs Java 17+: switch to an installed JDK 17 or stop here
    need_java()                        # (spark-submit starts Java with this JAVA_HOME)
    env = dict(os.environ, PYSPARK_PYTHON=sys.executable, PYSPARK_DRIVER_PYTHON=sys.executable)
    cmd = [spark_submit(), "--master", os.environ.get("SPARK_MASTER", "local[4]"), "--driver-memory", "2g",
           "--conf", "spark.ui.showConsoleProgress=false", "--conf", "spark.log.level=WARN",
           "--conf", "spark.sql.session.timeZone=Europe/Paris", job, lake, day]
    print("$ spark-submit " + " ".join(cmd[1:]), flush=True)
    return subprocess.call(cmd, env=env)


if __name__ == "__main__":
    sys.exit(main())
