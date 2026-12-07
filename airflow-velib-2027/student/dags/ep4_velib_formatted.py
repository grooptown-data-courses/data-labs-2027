"""Episode 4: raw -> formatted, one mapped task per file, then an asset event.
LAB.md, Episode 4. Check: python3 check.py 4"""
import pendulum
from airflow.sdk import Param, dag, task

from lib import velib
from lib.lake import STATUS_FORMATTED, formatted_folder, raw_folder


@dag(
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="Europe/Paris"),
    catchup=False,
    params={"day": Param("20261116", type="string", pattern=r"^\d{8}$", description="Day to format, yyyymmdd")},
    max_active_tasks=16,
    tags=["velib-lab"],
    doc_md=__doc__,
)
def velib_formatted():

    @task
    def list_raw_files(params=None) -> list[str]:
        folder = raw_folder("StationStatus", params["day"])
        # TODO 4.a  return the sorted NAMES (not paths) of the *.json files of folder;
        #           raise FileNotFoundError with a clear message when there is none
        return []

    @task(retries=1, retry_delay=pendulum.duration(seconds=5))
    def to_parquet(file_name: str, params=None) -> dict:
        day = params["day"]
        target = formatted_folder("StationStatus", day) / file_name.replace(".json", ".snappy.parquet")
        # TODO 4.b  rows = velib.raw_to_formatted(<raw file path>, target)
        #           a broken file raises ValueError: catch it, print "REJECTED <file>" and
        #           return {"file": file_name, "rows": 0, "rejected": True}
        return {"file": file_name, "rows": 0, "rejected": False}

    # TODO 4.c  this task produces the asset STATUS_FORMATTED: add outlets=[...] to @task
    @task
    def publish(results: list[dict], params=None, outlet_events=None) -> dict:
        results = list(results)
        summary = {
            "day": params["day"],
            "files": sum(not r["rejected"] for r in results),
            "rows": sum(r["rows"] for r in results),
            "rejected": [r["file"] for r in results if r["rejected"]],
        }
        # TODO 4.d  attach the summary to the asset event: outlet_events[STATUS_FORMATTED].extra = summary
        return summary

    # TODO 4.e  wire it: publish( to_parquet mapped over the list returned by list_raw_files() )


velib_formatted()
