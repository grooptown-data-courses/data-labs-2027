"""Part 0 - First look: Spark reads Kafka. Nothing to code: run it, read the output, answer the 3 questions below.

Before running the second half, in ANOTHER terminal (from the kafka-lab folder, with its Python environment):
  python solutions/ingest_data.py --source <this folder>/data/raw/stationfeed/station_status --topic velib-live --interval 2 --polls 20
(one poll of 200 stations every 2 seconds, 20 polls = 40 seconds).
Start it only when this script prints "Streaming: ...": the stream starts at offset `latest`, so what is sent before is never shown."""
import time

from pyspark.sql import functions as F

from common import BOOTSTRAP, LIVE_TOPIC, MESSAGE_SCHEMA, TOPIC, get_spark

spark = get_spark("part0-first-look")      # the first run downloads the Kafka connector (about 1 minute, needs internet)

# %% 0.1 Kafka as a normal (batch) source: read everything that is in the topic right now.
topic = spark.read.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP).option("subscribe", TOPIC).load()
topic.printSchema()
print("messages in", TOPIC, ":", topic.count())
(topic.select(F.col("key").cast("string"), F.col("value").cast("string"), "offset", "timestamp")
      .show(3, truncate=False))      # the whole value: polled_at is at its end
# Q1. `key` and `value` arrive as BINARY. What is the first thing you must do with `value` before using it?
# Q2. Each row has a Kafka `timestamp` AND the message has `polled_at`. Which one says when the bikes were counted?
#     Which would you use to compute "empty stations per hour"? (look at the two columns: are they close?)

# %% 0.2 The same topic as a STREAM. Only the read changes: readStream instead of read.
#      startingOffsets=latest: we only want what arrives from now on. Start the producer in the other terminal now.
live = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP).option("subscribe", LIVE_TOPIC)
    .option("startingOffsets", "latest")
    .load()
)
polls = (
    live.select(F.from_json(F.col("value").cast("string"), MESSAGE_SCHEMA).alias("m"))
    .select("m.polled_at", "m.station_id")
    .groupBy("polled_at").count()                  # a running count of messages per poll
)
query = (
    polls.writeStream.queryName("live")
    .format("console").outputMode("update")        # print only the rows that CHANGED in this micro-batch
    .trigger(processingTime="5 seconds")           # a micro-batch every 5 seconds
    .start()
)
print("Streaming: watch the micro-batches arrive; open http://localhost:4040 -> tab 'Structured Streaming'. Stops after 60 s.")
time.sleep(60)
print("last progress:", {k: query.lastProgress[k] for k in ("batchId", "numInputRows", "inputRowsPerSecond")} if query.lastProgress else None)
query.stop()
# Q3. Each poll has 200 stations, so every `polled_at` should count 200. Find a `polled_at` with 400 in the output.
#     Where do the extra 200 messages come from (think of the Kafka lab: at-least-once)? Which step of Part 1 removes them?
