"""Part 2 - fmt -> agg: join, groupBy, aggregate, and the same question in SQL.
Fill the TODO blocks. Run:  python part2_fmt_to_agg.py   then   python check_results.py 2
Questions Q2.1-Q2.4: answer them in my_answers.py."""
from pyspark.sql import functions as F

from common import AGG_OCCUPANCY, AGG_PROFILE, FMT_INFO, FMT_STATUS, get_spark, need, record, todo

need(FMT_STATUS, "Part 1 (step 1.7)", 2)
need(FMT_INFO, "Part 1 (step 1.5)", 2)
spark = get_spark("part2-fmt-to-agg")

# %% 2.1 Enrich: join the status rows with the station reference data (name, capacity)
status = spark.read.parquet(FMT_STATUS)
info = spark.read.parquet(FMT_INFO).select("station_id", "name", "capacity")
enriched = (
    None    # TODO 2.1: join status with info on station_id (info is tiny: broadcast it)
    # then keep only renting stations: a CLOSED station with 0 bike is not an "empty station problem"
    # then add columns: hour (hour of polled_at), fill_rate (bikes / capacity), is_empty (1 if bikes == 0 else 0)
    # skeleton (LAB.md Step 2.1): status.join(F.broadcast(___), "station_id").filter(F.col(___))
    #     .withColumn("hour", F.hour(___)).withColumn("fill_rate", F.col(___) / F.col(___))
    #     .withColumn("is_empty", (F.col("bikes") == 0).cast(___))
)
todo("2.1", enriched)
print("enriched rows:", enriched.count())
record("2.1", enriched.count())
# Q2.3 Why broadcast the station table?

# %% 2.2 Hourly occupancy of every station, every day -> agg (Parquet)
# One row per (station_id, date, hour) with: polls (count), avg_fill_rate (rounded to 3 decimals),
# min_bikes, empty_polls (sum of is_empty).
occupancy = None    # TODO 2.2: groupBy + agg
todo("2.2", occupancy)
occupancy.write.mode("overwrite").parquet(AGG_OCCUPANCY)
print("station-hours:", occupancy.count())
occupancy.orderBy("station_id", "date", "hour").show(5)

# %% 2.3 The 10 stations that are empty most often
# empty_share = average of is_empty (round to 4 decimals). Sort by empty_share desc, then station_id (so that ties are stable).
top_empty = None    # TODO 2.3: columns station_id, name, polls, empty_share
todo("2.3", top_empty)
top_empty.show(truncate=False)
first = top_empty.first()
record("2.3", [first["name"], first["empty_share"]])

# %% 2.4 The daily rhythm: for each hour of the day (0..23), over the whole network and both days:
#    avg_fill_rate, empty_share (share of polls with 0 bike), full_share (share of polls with 0 free dock). Round to 4 decimals.
rhythm = None       # TODO 2.4: columns hour, avg_fill_rate, empty_share, full_share
todo("2.4", rhythm)
rhythm.write.mode("overwrite").parquet(AGG_PROFILE)
rhythm.orderBy("hour").show(24)
# Q2.1 Which hour has the most empty stations?  Q2.2 Why is there a dip around 5-6 a.m.?

# %% 2.5 The same question as 2.3, in SQL. Same engine, same plan, same result.
enriched.createOrReplaceTempView("enriched")
query = """
    -- TODO 2.5: write the SQL query for the 10 most often empty stations (same columns, same rounding, same order)
"""
todo("2.5", query if "select" in query.lower() else None)
top_empty_sql = spark.sql(query)
same = (len(top_empty_sql.columns) == len(top_empty.columns) and top_empty_sql.exceptAll(top_empty).count() == 0
        and top_empty.exceptAll(top_empty_sql).count() == 0)
print("SQL result identical to the DataFrame one:", same)
record("2.5", same)
# Q2.4 DataFrame or SQL: what is the difference for Spark? (compare top_empty.explain() and top_empty_sql.explain())
