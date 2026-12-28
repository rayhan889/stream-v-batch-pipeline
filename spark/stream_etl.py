import os
import sys
import time
import logging

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pymongo import MongoClient
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common import TWEET_SCHEMA, build_transform_udf, transform
from metrics_listener import MetricsListener

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

KAFKA = os.getenv("KAFKA_BROKER", "localhost:9094")
TOPIC = os.getenv("TOPIC", "x-stream-nvda")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
SINK = os.getenv("SINK", "console")
TRIGGER = os.getenv("TRIGGER", "1 second")
STARTING = os.getenv("STARTING_OFFSETS", "latest")
CHECKPOINT = os.getenv("CHECKPOINT", f"../checkpoints/{TOPIC}-{SINK}")

PACKAGES = ",".join([
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
    "org.mongodb.spark:mongo-spark-connector_2.12:10.4.0",
])

builder = SparkSession.builder  # type: ignore
if os.getenv("SPARK_JARS_BAKED") != "1":
    builder = builder.config("spark.jars.packages", PACKAGES)

spark = (
    builder.appName(f"stream-{TOPIC}")
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "3")
        .config("spark.mongodb.write.connection.uri", MONGO_URI)
        .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")
spark.streams.addListener(MetricsListener(f"../metrics/{TOPIC}-{SINK}.jsonl"))

sentiment_udf = build_transform_udf(spark)
ticker = TOPIC.rsplit("-", 1)[-1].upper()

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA)
    .option("subscribe", TOPIC)
    .option("startingOffsets", STARTING)
    .option("failOnDataLoss", "false") # dev only false
    .load()
)

parsed = raw.select(
    F.from_json(F.col("value").cast("string"), TWEET_SCHEMA).alias("t"),
    F.col("timestamp").alias("kafkaTs"),
    F.col("partition").alias("kafkaPartition"),
    F.col("offset").alias("kafkaOffset"),
).select("t.*", "kafkaTs", "kafkaPartition", "kafkaOffset")

enriched = transform(parsed, sentiment_udf).withColumn("ticker", F.lit(ticker))

def write_to_mongo(batch_df: DataFrame, batch_id: int) -> None:

    logging.info(f"Writing batch {batch_id} to MongoDB...")
    
    batch_started_at = time.time()

    out = (batch_df
           .withColumn("_id", F.col("id"))
           .withColumn("batchId", F.lit(batch_id))
           .withColumn("processedAt", F.current_timestamp()))
    out.persist()
    n = out.count()
    counted_at = time.time()
    if n > 0:
        (out.write.format("mongodb").mode("append")
            .option("database", "thesis")
            .option("collection", "tweets_stream")
            .option("operationType", "replace")
            .option("upsertDocument", "true")
            .save())
    sink_committed_at = time.time()
    out.unpersist()

    with MongoClient(MONGO_URI) as client:
        client.thesis.batch_metrics.replace_one(
            {"_id": f"{TOPIC}:{batch_id}"},
            {"_id": f"{TOPIC}:{batch_id}", "topic": TOPIC, "batchId": batch_id, "rows": n,
             "batchStartedAt": batch_started_at, "sinkCommittedAt": sink_committed_at},
            upsert=True,
        )
    metrics_written_at = time.time()

    logging.info(
        f"Batch {batch_id} timing: rows={n} "
        f"count={(counted_at - batch_started_at) * 1000:.0f}ms "
        f"save={(sink_committed_at - counted_at) * 1000:.0f}ms "
        f"tail={(metrics_written_at - sink_committed_at) * 1000:.0f}ms "
        f"total={(metrics_written_at - batch_started_at) * 1000:.0f}ms"
    )

writer = enriched.writeStream.option("checkpointLocation", CHECKPOINT).trigger(processingTime=TRIGGER)

if SINK == "mongo":
    logging.info(f"Writing to MongoDB at {MONGO_URI}...")
    query = writer.foreachBatch(write_to_mongo).start()
else:
    query = (writer.format("console").outputMode("append")
             .option("truncate", "false").option("numRows", 20).start())

query.awaitTermination()