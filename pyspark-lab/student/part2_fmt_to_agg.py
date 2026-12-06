"""Part 2 - fmt -> agg: join, groupBy, aggregate, and the same question in SQL.
Fill the TODO blocks. Run:  python part2_fmt_to_agg.py   then   python check_results.py"""
from pyspark.sql import functions as F

from common import AGG_OCCUPANCY, AGG_PROFILE, FMT_INFO, FMT_STATUS, get_spark

spark = get_spark("part2-fmt-to-agg")

# %% 2.1 Enrich: join the status rows with the station reference data (name, capacity)
status = spark.read.parquet(FMT_STATUS)
info = spark.read.parquet(FMT_INFO).select("station_id", "name", "capacity")
enriched = (
    None    # TODO: join status with info on station_id (info is tiny: broadcast it)
    # then keep only renting stations: a CLOSED station with 0 bike is not an "empty station problem"
    # then add columns: hour (hour of polled_at), fill_rate (bikes / capacity), is_empty (1 if bikes == 0 else 0)
)
print("enriched rows:", enriched.count())

# %% 2.2 Hourly occupancy of every station, every day -> agg (Parquet)
# One row per (station_id, date, hour) with: polls (count), avg_fill_rate (rounded to 3 decimals),
# min_bikes, empty_polls (sum of is_empty).
occupancy = None    # TODO: groupBy + agg
occupancy.write.mode("overwrite").parquet(AGG_OCCUPANCY)
print("station-hours:", occupancy.count())
occupancy.orderBy("station_id", "date", "hour").show(5)

# %% 2.3 The 10 stations that are empty most often
# empty_share = average of is_empty (round to 4 decimals). Sort by empty_share desc, then station_id (so that ties are stable).
top_empty = None    # TODO: columns station_id, name, polls, empty_share
top_empty.show(truncate=False)

# %% 2.4 The daily rhythm: for each hour of the day (0..23), over the whole network and both days:
#    avg_fill_rate, empty_share (share of polls with 0 bike), full_share (share of polls with 0 free dock). Round to 4 decimals.
rhythm = None       # TODO: columns hour, avg_fill_rate, empty_share, full_share
rhythm.write.mode("overwrite").parquet(AGG_PROFILE)
rhythm.orderBy("hour").show(24)
# Q. Which hours have the most empty stations? Why is there a dip around 5-6 a.m.?

# %% 2.5 The same question as 2.3, in SQL. Same engine, same plan, same result.
enriched.createOrReplaceTempView("enriched")
top_empty_sql = spark.sql("""
    -- TODO: write the SQL query for the 10 most often empty stations
""")
print("SQL result identical to the DataFrame one:", top_empty_sql.exceptAll(top_empty).count() == 0
      and top_empty.exceptAll(top_empty_sql).count() == 0)
