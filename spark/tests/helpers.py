import json
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from common.schema import TWEET_SCHEMA

SAMPLE = Path(__file__).parents[2] / "bridge/data/samples/nvda_sample.ndjson"


def make_row(text, id_="1"):
    return (
        id_, id_, text, "h", "n", 0, 0, 0, "u",
        "2026-12-09T04:24:08.000Z", "2026-12-09T04:29:05.688Z", 1796790545688,
    )


def make_frame(spark: SparkSession, *texts) -> DataFrame:
    rows = [make_row(text, str(i)) for i, text in enumerate(texts)]
    return spark.createDataFrame(rows, TWEET_SCHEMA)


def load_sample_records() -> list[dict]:
    return [json.loads(line) for line in SAMPLE.read_text().splitlines()]


def load_sample(spark: SparkSession) -> DataFrame:
    rows = [
        tuple(record.get(field.name) for field in TWEET_SCHEMA.fields)
        for record in load_sample_records()
    ]
    return spark.createDataFrame(rows, TWEET_SCHEMA)
