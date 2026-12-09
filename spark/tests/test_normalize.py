from common.linguistic import analyse, correct_spelling, expand_slang_text
from common.normalize import normalize
from helpers import load_sample, load_sample_records, make_frame


def run(spark, *texts):
    return normalize(make_frame(spark, *texts)).collect()


def test_slang_with_uppercase_key_does_not_crash():
    assert expand_slang_text("on IG") == "on INSTAGRAM"


def test_slang_expanded_case_preserved_and_cashtags_untouched():
    assert expand_slang_text("u see $R and BTW") == "you see $R and BY THE WAY"


def test_spelling_corrects_only_unknown_alpha_words():
    assert correct_spelling("recieve") == "receive"
    assert correct_spelling("nvidia") == "nvidia"
    assert correct_spelling("10q") == "10q"
    assert correct_spelling("dont") == "dont"
    assert correct_spelling("atfer") == "after"


def test_analyse_drops_stopwords_keeps_negation_and_direction():
    out = analyse(["the", "stocks", "are", "not", "going", "down"])
    assert out["tokens"] == ["stocks", "not", "going", "down"]
    assert out["lemmas"] == ["stock", "not", "go", "down"]
    assert len(out["posTags"]) == 4


def test_pipeline_keeps_vader_text_and_builds_token_columns(spark):
    row = run(
        spark,
        "&amp; u SHOULD NOT panic!!! $NVDA @88bob https://t.co/x is $129.86 down 4% dont",
    )[0]
    assert row.cleanText == "& you SHOULD NOT panic!!! $NVDA @88bob is $129.86 down 4% dont"
    assert row.tickers == ["NVDA"]
    assert row.tokens == ["not", "panic", "down", "dont"]
    assert all(t.isalpha() for t in row.tokens)


def test_null_rows_dropped_and_empty_token_rows_survive(spark):
    rows = run(spark, "$NVDA https://t.co/x 123", None)
    assert len(rows) == 1
    assert rows[0].tokens == [] and rows[0].tickers == ["NVDA"]


def test_sample_file_runs_end_to_end(spark):
    out = normalize(load_sample(spark)).collect()
    assert len(out) == len(load_sample_records())
    assert all(len(r.tokens) == len(r.lemmas) == len(r.posTags) for r in out)
