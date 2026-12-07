"""Episode 3: fetch the live Vélib' feeds into the raw layer (retries, dynamic task mapping).
LAB.md, Episode 3. Check: python3 check.py 3"""
import pendulum
import requests
from airflow.sdk import dag, task

from lib.lake import FEEDS, VELIB_URL, raw_folder


@dag(
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="Europe/Paris"),
    catchup=False,
    tags=["velib-lab"],
    doc_md=__doc__,
)
def velib_raw():

    # TODO 3.a  give this task 3 retries, 20 s apart: @task(retries=..., retry_delay=pendulum.duration(seconds=...))
    @task
    def fetch(feed: str, base_url: str, data_interval_end=None, dag_run=None) -> dict:
        when = pendulum.instance(data_interval_end or dag_run.run_after).in_tz("Europe/Paris")
        folder = raw_folder(FEEDS[feed], when.format("YYYYMMDD"))
        folder.mkdir(parents=True, exist_ok=True)
        # TODO 3.b  response = requests.get(<base_url + feed + ".json">, timeout=30), then make an HTTP error fail
        #           the task (one method of the response does it)
        # TODO 3.c  write the bytes untouched to folder / f"{feed}_{when.format('HHmmss')}.json"
        # TODO 3.d  return {"feed": feed, "path": str(path), "bytes": <size>, "stations": <number of stations>}
        return {}

    @task
    def summary(results: list[dict]) -> dict:           # receives the XComs of every mapped fetch
        results = list(results)
        # TODO 3.e  return {"files": <number of results>, "stations": {feed: stations, ...}}
        return {}

    # TODO 3.f  one fetch per feed: fetch.partial(base_url=VELIB_URL).expand(feed=list(FEEDS)), then summary(...)


velib_raw()
