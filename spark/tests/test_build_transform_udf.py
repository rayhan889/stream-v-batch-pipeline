from datetime import datetime, timezone

import pytest
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

from pyspark.sql import functions as F

from common.build_transform_udf import build_transform_udf, transform
from helpers import load_sample, load_sample_records, make_frame

LABELS = {"positive", "negative", "neutral"}


@pytest.fixture(scope="module")
def sentiment_udf(spark):
    return build_transform_udf(spark)


def run(spark, sentiment_udf, *texts):
    return transform(make_frame(spark, *texts), sentiment_udf).collect()


def parse_utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def test_cleaning_feeds_scoring(spark, sentiment_udf):
    row = run(spark, sentiment_udf, "&amp; u GREAT stock &gt; https://t.co/abc   buy!!!")[0]
    assert row.cleanText == "& you GREAT stock > buy!!!"
    expected = SentimentIntensityAnalyzer().polarity_scores(row.cleanText)["compound"]
    assert row.sentiment == pytest.approx(expected)


def test_scoring_keeps_caps_and_punctuation_signal(spark, sentiment_udf):
    plain, shouted = run(spark, sentiment_udf, "this is great", "THIS IS GREAT!!!")
    assert shouted.sentiment > plain.sentiment > 0


def test_slang_expansion_does_not_hide_sentiment(spark, sentiment_udf):
    raw, = run(spark, sentiment_udf, "lol great")
    assert "lol" in raw.cleanText.lower()
    assert raw.sentiment > 0


@pytest.mark.parametrize(
    "text, label",
    [
        ("I love this, great stock!", "positive"),
        ("terrible awful crash", "negative"),
        ("$NVDA https://t.co/abc", "neutral"),
    ],
)
def test_label_follows_sentiment(spark, sentiment_udf, text, label):
    row = run(spark, sentiment_udf, text)[0]
    assert row.label == label
    assert row.sentiment is not None


def test_label_thresholds_are_consistent(spark, sentiment_udf):
    rows = run(spark, sentiment_udf, "great", "awful", "stock", "nice", "bad")
    for row in rows:
        if row.sentiment >= 0.05:
            assert row.label == "positive"
        elif row.sentiment <= -0.05:
            assert row.label == "negative"
        else:
            assert row.label == "neutral"


def test_null_text_rows_are_dropped(spark, sentiment_udf):
    rows = run(spark, sentiment_udf, "great stock", None)
    assert [r.id for r in rows] == ["0"]


def test_sample_has_no_row_loss(spark, sentiment_udf):
    records = load_sample_records()
    out = transform(load_sample(spark), sentiment_udf).collect()
    assert len(out) == len(records)
    assert {r.id for r in out} == {rec["id"] for rec in records}


def test_sample_has_no_parse_loss(spark, sentiment_udf):
    records = {rec["id"]: rec for rec in load_sample_records()}
    out = transform(load_sample(spark), sentiment_udf).collect()
    for row in out:
        record = records[row.id]
        assert row.cleanText is not None
        assert row.sentiment is not None and -1.0 <= row.sentiment <= 1.0
        assert row.label in LABELS
        assert row.postedAt.astimezone(timezone.utc) == parse_utc(record["postedAt"])
        assert row.scrapedAt.astimezone(timezone.utc) == parse_utc(record["scrapedAt"])


def test_sample_cleaning_leaves_no_urls_or_entities(spark, sentiment_udf):
    out = transform(load_sample(spark), sentiment_udf).collect()
    for row in out:
        assert "http" not in row.cleanText
        assert "&amp;" not in row.cleanText
        assert "\n" not in row.cleanText and "  " not in row.cleanText
        assert row.cleanText == row.cleanText.strip()


def test_sample_cashtags_survive_in_clean_text(spark, sentiment_udf):
    records = {rec["id"]: rec for rec in load_sample_records()}
    out = transform(load_sample(spark), sentiment_udf).collect()
    tagged = [r for r in out if "$NVDA" in records[r.id]["fullText"].upper()]
    assert tagged
    assert all("NVDA" in r.tickers for r in tagged)


def test_built_udf_scores_a_column_without_transform(spark, sentiment_udf):
    df = spark.createDataFrame([("great stock",), ("awful crash",), (None,)], "text string")
    scores = [r.score for r in df.select(sentiment_udf(F.col("text")).alias("score")).collect()]
    assert scores[0] > 0 > scores[1]
    assert scores[2] == 0.0
