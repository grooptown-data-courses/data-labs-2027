"""Episode 5: a DAG scheduled by an asset (data-aware scheduling). LAB.md, Episode 5. Check: python3 check.py 5"""
import pendulum
from airflow.sdk import dag, task

from lib import velib
from lib.lake import STATUS_FORMATTED, VELIB_USAGE, formatted_folder, usage_folder


@dag(
    schedule=None,                                        # TODO 5.a  run after each event of STATUS_FORMATTED
    start_date=pendulum.datetime(2026, 1, 1, tz="Europe/Paris"),
    catchup=False,
    tags=["velib-lab"],
    doc_md=__doc__,
)
def velib_usage():

    @task
    def pick_day(triggering_asset_events=None) -> str:
        # TODO 5.b  events = triggering_asset_events[STATUS_FORMATTED]; print them;
        #           return the "day" of the extra of the last event
        return ""

    @task(outlets=[VELIB_USAGE])
    def most_often_empty(day: str) -> list[dict]:
        polls = velib.station_poll(velib.load_formatted(formatted_folder("StationStatus", day)))
        top = velib.most_often_empty(polls)
        velib.write_table(top, usage_folder("StationsMostOftenEmpty", day))
        print(top.to_string())
        return velib.records(top)

    # TODO 5.c  a task occupancy_by_hour(day) like most_often_empty: velib.occupancy_by_hour(polls),
    #           written to usage_folder("OccupancyByHour", day), returning velib.records(table)

    # TODO 5.d  wire it: day = pick_day(), then both usage tasks take `day`
    pick_day()


velib_usage()
