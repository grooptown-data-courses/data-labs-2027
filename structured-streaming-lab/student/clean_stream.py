"""GIVEN - the cleaning of Part 1 (parse, deduplicate, validate) packaged as a function, so that Part 3 works
whether or not you finished Part 1. You do not need to edit this file."""
from pyspark.sql import functions as F

from common import BOOTSTRAP, MESSAGE_SCHEMA, TOPIC, load_station_info


def clean_stream(spark, max_offsets_per_trigger=10000):
    """The stream of VALID polls of RENTING stations: station_id, polled_at, bikes (ordered as Kafka delivers them)."""
    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", max_offsets_per_trigger)
        .load()
    )
    events = kafka.select(F.from_json(F.col("value").cast("string"), MESSAGE_SCHEMA).alias("m")).select(
        F.col("m.station_id").cast("long").alias("station_id"),
        F.to_timestamp("m.polled_at").alias("polled_at"),
        F.col("m.num_bikes_available").alias("bikes"),
        F.col("m.num_docks_available").alias("docks"),
        (F.col("m.is_renting") == 1).alias("is_renting"),
    )
    deduped = events.withWatermark("polled_at", "10 minutes").dropDuplicates(["station_id", "polled_at"])
    info = load_station_info(spark).select("station_id", "capacity")
    return (
        deduped.join(F.broadcast(info), "station_id", "inner")                 # unknown stations disappear
        .filter((F.col("bikes") >= 0) & (F.col("docks") >= 0) & (F.col("bikes") <= F.col("capacity")))
        .filter("is_renting")
        .select("station_id", "polled_at", "bikes")
    )
