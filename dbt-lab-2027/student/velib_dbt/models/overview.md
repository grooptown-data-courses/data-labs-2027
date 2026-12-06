{% docs __overview__ %}
# Vélib' dbt lab (Rodez, January 2027)

Bike stations of the Paris Vélib' network, polled every 5 minutes on 16 and 17 November 2026:
the **same data as the Day 1 PySpark lab**. Day 1 transformed it with Spark in files (`raw -> fmt -> agg`);
today the same transformations run **inside the warehouse, in SQL, with dbt**.

| Layer | dbt folder | Day 1 twin | Materialization |
|---|---|---|---|
| landing (sources) | `models/staging/_velib_landing__sources.yml` | `raw` | not built by dbt |
| staging | `models/staging` | `fmt` (Part 1.3-1.4) | view |
| intermediate | `models/intermediate` | Part 1.6 (validation) | view |
| marts | `models/marts` | `fmt` + `agg` (Parts 1.7, 2, 3) | table |

Click the blue lineage button (bottom right) to see the whole graph.
{% enddocs %}

{% docs fct_station_status %}
The **valid** polls only: one row per (station, poll), duplicates removed, invalid rows moved to
`rejected_station_status`. Day 1 twin: the `fmt/stationfeed/station_status` Parquet folder (110,452 rows).
{% enddocs %}
