from datetime import datetime, timezone

import pytest
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

from common.build_transform_udf import build_transform_udf
from helpers import load_sample, load_sample_records, make_frame

LABELS = {"positive", "negative", "neutral"}


def run(spark, *texts):
    return build_transform_udf(make_frame(spark, *texts)).collect()


def parse_utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def test_cleaning_feeds_scoring(spark):
    row = run(spark, "&amp; u GREAT stock &gt; https://t.co/abc   buy!!!")[0]
    assert row.cleanText == "& you GREAT stock > buy!!!"
    expected = SentimentIntensityAnalyzer().polarity_scores(row.cleanText)["compound"]
    assert row.sentiment == pytest.approx(expected)


def test_scoring_keeps_caps_and_punctuation_signal(spark):
    plain, shouted = run(spark, "this is great", "THIS IS GREAT!!!")
    assert shouted.sentiment > plain.sentiment > 0


def test_slang_expansion_does_not_hide_sentiment(spark):
    raw, = run(spark, "lol great")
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
def test_label_follows_sentiment(spark, text, label):
    row = run(spark, text)[0]
    assert row.label == label
    assert row.sentiment is not None


def test_label_thresholds_are_consistent(spark):
    rows = run(spark, "great", "awful", "stock", "nice", "bad")
    for row in rows:
        if row.sentiment >= 0.05:
            assert row.label == "positive"
        elif row.sentiment <= -0.05:
            assert row.label == "negative"
        else:
            assert row.label == "neutral"


def test_null_text_rows_are_dropped(spark):
    rows = run(spark, "great stock", None)
    assert [r.id for r in rows] == ["0"]


def test_sample_has_no_row_loss(spark):
    records = load_sample_records()
    out = build_transform_udf(load_sample(spark)).collect()
    assert len(out) == len(records)
    assert {r.id for r in out} == {rec["id"] for rec in records}


def test_sample_has_no_parse_loss(spark):
    records = {rec["id"]: rec for rec in load_sample_records()}
    out = build_transform_udf(load_sample(spark)).collect()
    for row in out:
        record = records[row.id]
        assert row.cleanText is not None
        assert row.sentiment is not None and -1.0 <= row.sentiment <= 1.0
        assert row.label in LABELS
        assert row.postedAt.astimezone(timezone.utc) == parse_utc(record["postedAt"])
        assert row.scrapedAt.astimezone(timezone.utc) == parse_utc(record["scrapedAt"])


def test_sample_cleaning_leaves_no_urls_or_entities(spark):
    out = build_transform_udf(load_sample(spark)).collect()
    for row in out:
        assert "http" not in row.cleanText
        assert "&amp;" not in row.cleanText
        assert "\n" not in row.cleanText and "  " not in row.cleanText
        assert row.cleanText == row.cleanText.strip()


def test_sample_cashtags_survive_in_clean_text(spark):
    records = {rec["id"]: rec for rec in load_sample_records()}
    out = build_transform_udf(load_sample(spark)).collect()
    tagged = [r for r in out if "$NVDA" in records[r.id]["fullText"].upper()]
    assert tagged
    assert all("NVDA" in r.tickers for r in tagged)
