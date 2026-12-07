"""Part 0 - First look: Spark reads Kafka. Nothing to code: run it, read the output, answer Q0.1-Q0.6 in my_answers.py.

You need TWO terminals, both in this folder with the venv active (LAB.md, Part 0, step by step):
  terminal 1:  python part0_first_look.py      wait until it prints  "Streaming: ..."
  terminal 2:  python live_producer.py         one poll (200 messages) every 2 s, 20 polls
The stream starts at offset `latest`: what is sent BEFORE "Streaming: ..." is never shown (question Q0.6).
Then: python check_results.py 0"""
import time

from pyspark.sql import functions as F

from common import BOOTSTRAP, LIVE_TOPIC, MESSAGE_SCHEMA, TOPIC, get_spark, record

spark = get_spark("part0-first-look")      # the first run downloads the Kafka connector (about 1 minute, needs internet)

# %% 0.1 Kafka as a normal (batch) source: read everything that is in the topic right now.
topic = spark.read.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP).option("subscribe", TOPIC).load()
topic.printSchema()
n = topic.count()
print("messages in", TOPIC, ":", n)
record("0.1", n)
(topic.select(F.col("key").cast("string"), F.col("value").cast("string"), "offset", "timestamp")
      .show(3, truncate=False))      # the whole value: polled_at is at its end
# Q0.1 `key` and `value` arrive as BINARY. What must you do with `value` before using its fields?
# Q0.2 Each row has a Kafka `timestamp` AND the message has `polled_at`. Which one says when the bikes were counted,
#      so which one do you use for "empty stations per hour"? (compare the two columns above: are they close?)

# %% 0.2 Another topic, read as a STREAM. Only the read changes: readStream instead of read.
#      startingOffsets=latest: we only want what arrives from now on.
live = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP).option("subscribe", LIVE_TOPIC)
    .option("startingOffsets", "latest")
    .load()
)
polls = (
    live.select(F.from_json(F.col("value").cast("string"), MESSAGE_SCHEMA).alias("m"))
    .select("m.polled_at", "m.station_id")
    .groupBy("polled_at").count()                  # a running count of messages per poll (the result table)
)
query = (
    polls.writeStream.queryName("live")
    .format("console").outputMode("update")        # print only the rows that CHANGED in this micro-batch
    .option("truncate", False)
    .trigger(processingTime="5 seconds")           # a micro-batch every 5 seconds
    .start()
)
print("\nStreaming: NOW start the producer in the other terminal:  python live_producer.py\n"
      "Spark UI: http://localhost:4040/StreamingQuery/  (tab 'Structured Streaming'). Stops by itself (at most 90 s).",
      flush=True)
t0, last_rows_at, rows, batches, hinted = time.time(), None, 0, set(), False
while time.time() - t0 < 90:
    time.sleep(1)
    for p in query.recentProgress:
        if p["numInputRows"] and p["batchId"] not in batches:
            batches.add(p["batchId"])
            rows += p["numInputRows"]
            last_rows_at = time.time()
    if not rows and not hinted and time.time() - t0 > 30:
        hinted = True
        print(">>> no message yet after 30 s: is python live_producer.py running in the other terminal?", flush=True)
    if rows >= 4000 and time.time() - last_rows_at > 8:   # the 20 polls are in, and nothing new for 8 s
        break
query.stop()
print(f"micro-batches with data: {len(batches)}, live messages read: {rows}")
record("0.2", {"batches_with_data": len(batches), "messages": rows})
# Q0.3 Each poll has 200 stations, so every `polled_at` should count 200. One `polled_at` reaches 400: which one?
# Q0.4 Where do the extra 200 messages come from?          Q0.5 Which step of Part 1 removes them?
# Q0.6 What does the stream show of the messages sent BEFORE it printed "Streaming: ..."? (startingOffsets=latest)
