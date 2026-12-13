"""Part 3 - window functions: the batch twin of the Kafka lab (changes -> empty-station events).
Fill the TODO blocks. Run:  python part3_empty_events.py   then   python check_results.py 3
Read the LAB.md box "Window functions" first. Questions Q3.1-Q3.4: answer them in my_answers.py. (*) = optional."""
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import AGG_EVENTS, FMT_INFO, FMT_STATUS, get_spark, need, record, todo

need(FMT_STATUS, "Part 1 (step 1.7)", 3)
spark = get_spark("part3-empty-events")
status = spark.read.parquet(FMT_STATUS).filter("is_renting")
info = spark.read.parquet(FMT_INFO).select("station_id", "name")

# %% 3.1 What did each station look like at the PREVIOUS poll? lag() reads the previous row of the same station.
w = Window.partitionBy("station_id").orderBy("polled_at")
with_prev = None    # TODO 3.1: columns station_id, polled_at, bikes, prev_bikes (= lag of bikes over w); drop the rows without previous poll
todo("3.1", with_prev)
print("rows with a previous poll:", with_prev.count())
record("3.1", with_prev.count())

# %% 3.2 Kafka lab, exercise 2: a station "changes" when its number of bikes differs from the previous poll
changes = None      # TODO 3.2
todo("3.2", changes)
print("polls with a change:", changes.count(), "of", with_prev.count())
record("3.2", changes.count())
changes.groupBy("station_id").count().orderBy(F.desc("count"), "station_id").show(5)

# %% 3.3 Kafka lab, exercise 3: "became_empty" (had bikes, now 0) and "no_longer_empty" (had 0, now has bikes)
events = None       # TODO 3.3: columns station_id, polled_at, event
todo("3.3", events)
events.write.mode("overwrite").parquet(AGG_EVENTS)
events.groupBy("event").count().orderBy("event").show()
# Q3.3 A station became empty DURING the 85-minute outage of the feed: what does your events table show?

# %% 3.4 (*) How long do stations stay empty? Pair each became_empty with the NEXT event of the same station
#     (lead() is lag()'s mirror). Give: number of empty periods, average minutes, and the 5 longest periods with the station name.
n_periods, avg_minutes = None, None      # TODO 3.4 (*): two numbers (avg rounded to 1 decimal)
if n_periods is not None:
    record("3.4", [n_periods, avg_minutes])

# %% 3.5 Where did the data go? Find the holes in the feed itself: one row per distinct poll time, whatever the station.
#     A poll comes every 5 minutes. Show every poll that comes more than 7.5 minutes after the previous one.
#     Spark will WARN about "No Partition Defined for Window": read it, it is a lesson.
# Skeleton (LAB.md Step 3.5): polls = status.select("polled_at").___()  ;  w_all = Window.orderBy("polled_at")
#   gaps = polls.withColumn("prev_poll", F.lag(___).over(w_all)).withColumn("gap_minutes", (... - ...) / 60).filter(...)
gaps = None         # TODO 3.5: one row per hole, with a column gap_minutes
todo("3.5", gaps)
gaps.show(truncate=False)
record("3.5", sorted(round(r["gap_minutes"]) for r in gaps.collect()))
# Q3.1 What does the warning mean?  Q3.2 What are the two holes of about 10 minutes?

# %% 3.6 (*) A rebalancing truck drops many bikes at once. Find the time of day of the jumps of 10 bikes or more
#     between two polls (absolute difference), most frequent first.
truck_time = None   # TODO 3.6 (*): the most frequent time of day, as a "HH:mm" string
if truck_time is not None:
    record("3.6", truck_time)
# Q3.4 (*) What happens at that time?
