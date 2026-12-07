"""GIVEN - the cleaning of Part 1 (parse, deduplicate, validate) packaged as functions, so that Part 3 (and the
catch-up of Part 2) work whether or not you finished Part 1. You do not need to edit this file.
Try Part 1 yourself before you read it: it is the answer of steps 1.2-1.4."""
from pyspark.sql import functions as F

from common import BOOTSTRAP, MESSAGE_SCHEMA, TOPIC, load_station_info


def valid_polls(spark, max_offsets_per_trigger=10000):
    """The stream of VALID polls (all stations, open or closed): station_id, polled_at, bikes, docks, is_renting."""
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
        .drop("capacity")
    )


def clean_stream(spark, max_offsets_per_trigger=10000):
    """The stream of VALID polls of RENTING stations: station_id, polled_at, bikes (ordered as Kafka delivers them)."""
    return valid_polls(spark, max_offsets_per_trigger).filter("is_renting").select("station_id", "polled_at", "bikes")
