"""Data code of the lab (given): Vélib' JSON -> clean table -> usage tables, with pandas.

The lab is about orchestration: you call these functions from your tasks. They are plain Python,
so they can be tested without Airflow (Episode 6). Same rules as the Spark SQL version of the course:
DISTINCT polls, no negative counts, closed stations left out, hours in Paris time.
"""
import json
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import pandas as pd

DROP = ["num_bikes_available_types", "numBikesAvailable", "numDocksAvailable", "station_opening_hours"]


def status_to_frame(payload: dict) -> pd.DataFrame:
    """One row per station of a station_status.json answer."""
    df = pd.DataFrame(payload["data"]["stations"])
    # [{"mechanical": 5}, {"ebike": 3}] -> two columns
    by_type = df["num_bikes_available_types"].apply(lambda types: {k: v for t in types for k, v in t.items()})
    df["mechanical"] = by_type.apply(lambda d: d.get("mechanical", 0))
    df["ebike"] = by_type.apply(lambda d: d.get("ebike", 0))
    df["last_reported"] = pd.to_datetime(df["last_reported"], unit="s", utc=True)
    df["fetched_at"] = pd.to_datetime(payload["lastUpdatedOther"], unit="s", utc=True)
    # the camelCase copies are not standard GBFS and may disappear: errors="ignore"
    return df.drop(columns=DROP, errors="ignore")


def raw_to_formatted(raw_file: Path, parquet_file: Path) -> int:
    """Convert one raw JSON file into one Parquet file; return the number of rows.
    A broken file (truncated JSON) raises ValueError (json.JSONDecodeError is a ValueError)."""
    payload = json.loads(Path(raw_file).read_text(encoding="utf-8"))
    df = status_to_frame(payload)
    Path(parquet_file).parent.mkdir(parents=True, exist_ok=True)
    # microseconds: Spark (later in the course) cannot read pandas' nanoseconds
    df.to_parquet(parquet_file, coerce_timestamps="us")   # same name at every run = overwrite, safe to retry
    return len(df)


def load_formatted(folder: Path) -> pd.DataFrame:
    """Read every Parquet file of a formatted day. The catch-up file (`_catchup.snappy.parquet`, written by
    catchup.py 5) is used only when the folder has no other file: once your own Episode 4 ran, it is ignored."""
    files = sorted(Path(folder).glob("*.parquet"))
    own = [f for f in files if not f.name.startswith("_catchup")]
    files = own or files
    if not files:
        raise FileNotFoundError(f"no Parquet file in {folder}")
    return pd.concat((pd.read_parquet(f) for f in files), ignore_index=True)


def station_poll(df: pd.DataFrame) -> pd.DataFrame:
    """One row per station and per poll: a retried API call can store the same poll twice."""
    cols = ["station_id", "fetched_at", "num_bikes_available", "num_docks_available", "is_renting"]
    df = df[cols].drop_duplicates()
    return df[(df.num_bikes_available >= 0) & (df.num_docks_available >= 0)]


def _round1(x: float) -> float:
    """ROUND(x, 1) as in SQL (half up), not Python's banker's rounding."""
    return float(Decimal(repr(float(x))).quantize(Decimal("0.1"), rounding=ROUND_HALF_UP))


def most_often_empty(polls: pd.DataFrame, top: int = 10) -> pd.DataFrame:
    """Stations with the highest share of polls without any bike (open stations only)."""
    p = polls[polls.is_renting == 1].assign(is_empty=lambda d: (d.num_bikes_available == 0).astype(int))
    g = p.groupby("station_id").agg(polls=("is_empty", "size"), empty_polls=("is_empty", "sum")).reset_index()
    g["empty_pct"] = [_round1(100 * e / n) for e, n in zip(g["empty_polls"], g["polls"])]
    return g.sort_values(["empty_pct", "station_id"], ascending=[False, True]).head(top).reset_index(drop=True)


def occupancy_by_hour(polls: pd.DataFrame, tz: str = "Europe/Paris") -> pd.DataFrame:
    """For each hour of the day (Paris time): polls, how full the stations are, share of empty stations."""
    p = polls[polls.is_renting == 1].copy()
    p["hour"] = p.fetched_at.dt.tz_convert(tz).dt.hour
    usable = p.num_bikes_available + p.num_docks_available
    p["fill_rate"] = (p.num_bikes_available / usable).where(usable > 0)      # NULL when no usable dock
    p["is_empty"] = (p.num_bikes_available == 0).astype(int)
    g = p.groupby("hour").agg(polls=("fetched_at", "nunique"), fill_rate=("fill_rate", "mean"),
                              empty_share=("is_empty", "mean")).reset_index()
    return pd.DataFrame({"hour": g["hour"], "polls": g["polls"],
                         "occupancy_pct": [_round1(100 * x) for x in g["fill_rate"]],
                         "empty_pct": [_round1(100 * x) for x in g["empty_share"]]})


def write_table(df: pd.DataFrame, folder: Path) -> Path:
    """Write a usage table as ONE file with a fixed name: a second run overwrites it (safe to retry)."""
    Path(folder).mkdir(parents=True, exist_ok=True)
    target = Path(folder) / "part-0.snappy.parquet"
    df.to_parquet(target, index=False)
    return target


def records(df: pd.DataFrame) -> list:
    """DataFrame -> plain JSON-friendly list of dicts (numpy ints are not JSON)."""
    return json.loads(df.to_json(orient="records"))
