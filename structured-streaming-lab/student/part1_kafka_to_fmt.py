"""Part 1 - Kafka -> fmt: the cleaning of Day 1 (parse, type, deduplicate, validate), now on a STREAM.
Fill the TODO blocks (LAB.md, Part 1). Run:  python part1_kafka_to_fmt.py   then   python check_results.py 1
Changed your code? python reset.py part1 first (the checkpoint remembers what was already read)."""
from pyspark.sql import functions as F

from common import (BOOTSTRAP, FMT_REJECTED, FMT_STATUS, MESSAGE_SCHEMA, TOPIC, checkpoint, get_spark,
                    load_station_info, todo, watch)

spark = get_spark("part1-kafka-to-fmt")

# %% 1.1 Read the topic as a STREAM (given). Every Kafka record has: key, value (bytes!), topic, partition, offset, timestamp.
kafka = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")        # first run only: after that the checkpoint remembers where we stopped
    .option("maxOffsetsPerTrigger", 10000)        # at most 10 000 messages per micro-batch (114 000 messages = 12 batches)
    .load()
)

# %% 1.2 Parse. `value` is JSON text: cast it to string, then F.from_json(<column>, MESSAGE_SCHEMA).
#      Keep these columns, with these names:  station_id (long), polled_at (timestamp), bikes, docks, is_renting (boolean).
#      polled_at is the EVENT time ("2026-11-16T08:05:00" -> F.to_timestamp), not the Kafka `timestamp` column.
events = None   # TODO
events = todo("1.2", events)

# %% 1.3 Deduplicate. The same poll was sent twice (a retry): a poll is identified by (station, poll time).
#      On a stream Spark must remember every key it has seen, forever, unless you give it a WATERMARK:
#      events.withWatermark("polled_at", "10 minutes") says "a poll older than max(polled_at) - 10 min will not come again".
deduped = None  # TODO: withWatermark(...) then dropDuplicates([...])   (the event-time column MUST be in the dropDuplicates list)
deduped = todo("1.3", deduped)

# %% 1.4 Validate against the reference data. `info` is a normal (static) DataFrame joined to the stream: a stream-static join.
#      Same reasons, same order as Day 1:  unknown_station (no capacity), negative_value (bikes or docks < 0), over_capacity (bikes > capacity).
info = load_station_info(spark).select("station_id", "capacity")
checked = None  # TODO: deduped LEFT join F.broadcast(info) on "station_id", then withColumn("reject_reason", F.when(...)...)
valid = None    # TODO: rows without reject_reason, drop the columns capacity and reject_reason
rejected = None  # TODO: rows with a reject_reason; keep station_id, polled_at, bikes, docks, reject_reason
checked, valid = todo("1.4", checked, valid)

# %% 1.5 Write fmt as Parquet, partitioned by day. The CHECKPOINT folder is what makes the query restartable.
q_valid = (
    valid.withColumn("date", F.to_date("polled_at"))
    .repartition("date")                          # a stream writes at EVERY micro-batch: without this, many tiny files per batch
    .writeStream.queryName("fmt")
    .format("parquet").outputMode("append")
    .option("path", FMT_STATUS)
    .option("checkpointLocation", checkpoint("part1_fmt"))
    .partitionBy("date")
    .trigger(availableNow=True)                   # process everything that is in the topic NOW, then stop
    .start()
)

# %% 1.6 (*) Rejected rows are kept too, with the reason. A second query: copy 1.5 and change the three things that differ.
q_rejected = None   # TODO: path FMT_REJECTED, checkpoint "part1_rejected", no partitionBy, no repartition

watch(q_valid, "fmt")
if q_rejected is not None:
    watch(q_rejected, "rejected")
print("fmt rows:", spark.read.parquet(FMT_STATUS).count())
# Q1.1 How many micro-batches WITH DATA did the fmt query run (the [fmt] lines above)?
# Q1.2 Why does the job above stop, although a stream is "never finished"?
# Q1.3 The dedup state is cleaned by the watermark. Without a watermark, what happens to the memory of a query that runs for a year?
# Q1.4 Why does each query get its OWN checkpoint folder (1.6: never share one)?
# Answer in my_answers.py, then: python check_results.py 1
