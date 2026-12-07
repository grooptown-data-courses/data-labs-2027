"""Old name of the dbt lab checker, kept so that older notes still work. Use check.py:
    python ../check.py            every step and question, Parts 0-4, with a % per part
This file runs check.py on Parts 1-3 with the same arguments (a path to velib.duckdb, --target bigquery).
"""
import runpy
import sys
from pathlib import Path

sys.argv = [str(Path(__file__).with_name("check.py")), "1", "2", "3", *sys.argv[1:]]
runpy.run_path(sys.argv[0], run_name="__main__")
