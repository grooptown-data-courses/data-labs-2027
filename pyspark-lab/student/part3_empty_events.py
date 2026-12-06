"""Part 3 - window functions: the batch twin of the Kafka lab (changes -> empty-station events).
Fill the TODO blocks. Run:  python part3_empty_events.py   then   python check_results.py"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import AGG_EVENTS, FMT_INFO, FMT_STATUS, get_spark

spark = get_spark("part3-empty-events")
status = spark.read.parquet(FMT_STATUS).filter("is_renting")
info = spark.read.parquet(FMT_INFO).select("station_id", "name")

# %% 3.1 What did each station look like at the PREVIOUS poll? lag() reads the previous row of the same station.
w = Window.partitionBy("station_id").orderBy("polled_at")
with_prev = None    # TODO: columns station_id, polled_at, bikes, prev_bikes (= lag of bikes over w); drop the rows without previous poll
print("rows with a previous poll:", with_prev.count())

# %% 3.2 Kafka lab, exercise 2: a station "changes" when its number of bikes differs from the previous poll
changes = None      # TODO
print("polls with a change:", changes.count(), "of", with_prev.count())
changes.groupBy("station_id").count().orderBy(F.desc("count"), "station_id").show(5)

# %% 3.3 Kafka lab, exercise 3: "became_empty" (had bikes, now 0) and "no_longer_empty" (had 0, now has bikes)
events = None       # TODO: columns station_id, polled_at, event
events.write.mode("overwrite").parquet(AGG_EVENTS)
events.groupBy("event").count().orderBy("event").show()

# %% 3.4 (*) How long do stations stay empty? Pair each became_empty with the NEXT event of the same station
#     (lead() is lag()'s mirror). Give: number of empty periods, average minutes, and the 5 longest periods with the station name.

# %% 3.5 Where did the data go? Find the holes in the feed itself: one row per distinct poll time, whatever the station.
#     A poll comes every 5 minutes. Show every poll that comes more than 7.5 minutes after the previous one.
#     Spark will WARN about "No Partition Defined for Window": read it, it is a lesson.

# %% 3.6 (*) A rebalancing truck drops many bikes at once. Find the time of day of the jumps of 10 bikes or more
#     between two polls (absolute difference), most frequent first.
