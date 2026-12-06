"""Part 3 - Empty-station events with STATE: the stream twin of Day 1 Part 3 and of Kafka lab exercises 2-3.
Fill the TODO blocks. Run:  python part3_empty_events_state.py   then   python check_results.py"""
import pandas as pd
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupState, GroupStateTimeout

from clean_stream import clean_stream
from common import AGG_EVENTS, checkpoint, get_spark, watch

spark = get_spark("part3-empty-events-state")
clean = clean_stream(spark)     # GIVEN: the valid polls of renting stations (station_id, polled_at, bikes), straight from Kafka

# %% 3.1 On Day 1 you used lag() over a window. Try it on a stream (given) and read the error message.
try:
    w = Window.partitionBy("station_id").orderBy("polled_at")
    clean.select("station_id", F.lag("bikes").over(w)).writeStream.format("console").start()
except Exception as e:                             # noqa: BLE001
    print("lag() on a stream is refused:", str(e).splitlines()[0][:160])
# Q1. Why can Spark not compute "the previous row" on a stream? What do we keep instead?

# %% 3.2 The state of one station = "was it empty at its previous poll?". Spark calls detect() once per station and per
#      micro-batch, with the NEW rows of that station and the state left by the previous micro-batch.
def detect(key, batches, state: GroupState):
    rows = pd.concat(list(batches)).sort_values("polled_at")      # the rows of a micro-batch are NOT ordered: sort by event time
    was_empty = state.get[0] if state.exists else None            # None = the first time we see this station
    events = []
    for polled_at, bikes in zip(rows["polled_at"], rows["bikes"]):
        is_empty = bool(bikes == 0)
        # TODO: if we know the previous state (was_empty is not None) and it differs from is_empty, append a tuple
        #       (key[0], polled_at, "became_empty" or "no_longer_empty") to `events`
        was_empty = is_empty
    state.update((was_empty,))                                    # remembered for the next micro-batch (and saved in the checkpoint)
    yield pd.DataFrame(events, columns=["station_id", "polled_at", "event"])


# %% 3.3 Apply it to every station (given): state = one boolean per station, output = the events, append mode.
events = clean.groupBy("station_id").applyInPandasWithState(
    detect,
    outputStructType="station_id long, polled_at timestamp, event string",
    stateStructType="was_empty boolean",
    outputMode="append",
    timeoutConf=GroupStateTimeout.NoTimeout,
)
q = (
    events.writeStream.queryName("events")
    .format("parquet").outputMode("append")
    .option("path", AGG_EVENTS)
    .option("checkpointLocation", checkpoint("part3_events"))
    .trigger(availableNow=True)
    .start()
)
watch(q, "events")
spark.read.parquet(AGG_EVENTS).groupBy("event").count().orderBy("event").show()
# Q2. Compare with Day 1 (Part 3.3): 784 / 770. Same numbers from a stream and from a window function.
# Q3. The state holds one boolean per station. What happens to it if the script is restarted? (look in
#     data/stream/_checkpoints/part3_events/state). And with 1 500 stations? With millions of keys? (hint: timeouts)

# %% 3.4 (*) What if a retry duplicate arrived AFTER the next poll, outside the 10-minute watermark of clean_stream()?
#     Would detect() create a wrong event? Write down the case, then think about how to make detect() robust
#     (keep the last polled_at in the state and ignore older rows).
