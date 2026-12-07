"""The data lake of the lab and its assets (given: read it, do not change it).

Inside the Airflow containers your home folder is /home/airflow, so the lake is /home/airflow/datalake.
compose.yaml mounts it from ./datalake on your laptop: every file a task writes appears there too.
"""
from pathlib import Path

from airflow.sdk import Asset

LAKE = Path.home() / "datalake"
VELIB_URL = "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/"
# GBFS feed name -> {TableName} folder of the lake
FEEDS = {"station_status": "StationStatus", "station_information": "StationInformation"}

# Assets: named pieces of data that DAGs produce and consume (data-aware scheduling, Episode 4 and 5).
# A task with outlets=[STATUS_FORMATTED] emits an "asset event" when it succeeds;
# a DAG with schedule=[STATUS_FORMATTED] runs after each such event.
STATUS_FORMATTED = Asset(name="velib_status_formatted",
                         uri="file:///home/airflow/datalake/formatted/velib/StationStatus")
VELIB_USAGE = Asset(name="velib_usage",
                    uri="file:///home/airflow/datalake/usage/velibAnalysis")


def raw_folder(entity: str, day: str) -> Path:
    """raw/velib/<TableName>/<yyyymmdd>/: the files exactly as the source sent them."""
    return LAKE / "raw" / "velib" / entity / day


def formatted_folder(entity: str, day: str) -> Path:
    """formatted/velib/<TableName>/<yyyymmdd>/: one Parquet file per raw file, clean types."""
    return LAKE / "formatted" / "velib" / entity / day


def usage_folder(table: str, day: str) -> Path:
    """usage/velibAnalysis/<TableName>/<yyyymmdd>/: the answers to business questions."""
    return LAKE / "usage" / "velibAnalysis" / table / day
