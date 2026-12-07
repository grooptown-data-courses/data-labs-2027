"""Part 3 - Empty-station events with STATE: the stream twin of Day 1 Part 3 and of Kafka lab exercises 2-3.
Reads Kafka directly (not Part 1 or 2). Fill the TODO block (LAB.md, Part 3).
Run:  python part3_empty_events_state.py   then   python check_results.py 3
Changed your code? python reset.py part3 first."""
import pandas as pd
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupState, GroupStateTimeout

from clean_stream import clean_stream
from common import AGG_EVENTS, checkpoint, get_spark, record, watch

spark = get_spark("part3-empty-events-state")
clean = clean_stream(spark)     # GIVEN: the valid polls of renting stations (station_id, polled_at, bikes), straight from Kafka

# %% 3.1 On Day 1 you used lag() over a window. Try it on a stream (given) and read the error message.
try:
    w = Window.partitionBy("station_id").orderBy("polled_at")
    clean.select("station_id", F.lag("bikes").over(w)).writeStream.format("console").start()
except Exception as e:                             # noqa: BLE001
    print("lag() on a stream is refused:", str(e).splitlines()[0][:160])
    record("3.1", type(e).__name__)
# Q3.1 Why can Spark not compute "the previous row" on a stream? What do we keep instead?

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
if spark.read.parquet(AGG_EVENTS).count() == 0:
    print(">>> 0 events written. TODO 3.2 still empty? Fill it. Already filled? The checkpoint remembers that every "
          "message was read, so nothing was processed again: python reset.py part3, then run this script again.")
# Same numbers as Day 1 (Part 3.3) and the Kafka lab exercise 3: 784 / 770, from a stream and from a window function.
# Q3.2 Why must the first poll of a station never create an event?
# Q3.3 The state holds one boolean per station. What happens to it when the script is restarted?
#      (look in data/stream/_checkpoints/part3_events/state)
# Q3.4 With millions of keys that stop sending (stations removed for ever), what keeps the state from growing for ever?

# %% 3.5 (*) What if a retry duplicate arrived AFTER the next poll, outside the 10-minute watermark of clean_stream()?
#     Q3.5 Would detect() create a wrong event? How would you make detect() robust?
# Answer in my_answers.py, then: python check_results.py 3
