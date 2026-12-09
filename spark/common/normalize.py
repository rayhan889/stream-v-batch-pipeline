from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from common.linguistic import expand_slang, linguistic_features

ISO_FMT = "yyyy-MM-dd'T'HH:mm:ss.SSSX"


def clean_text(text: Column) -> Column:
    c = F.regexp_replace(text, "&gt;", ">")
    c = F.regexp_replace(c, "&lt;", "<")
    c = F.regexp_replace(c, "&amp;", "&")
    c = F.regexp_replace(c, r"https?://\S+", "")
    c = F.regexp_replace(c, r"\s+", " ")
    return F.trim(expand_slang(F.trim(c)))


def extract_tickers(clean: Column) -> Column:
    cashtags = F.regexp_extract_all(clean, F.lit(r"\$([A-Za-z]{1,6})\b"), F.lit(1))
    return F.array_distinct(F.transform(cashtags, F.upper))


def tokenize(clean: Column) -> Column:
    t = F.lower(clean)
    t = F.regexp_replace(t, r"@\w+|\$[a-z]\w*", " ")
    t = F.regexp_replace(t, r"\$?\d[\d,]*(\.\d+)?%?", " ")
    t = F.regexp_replace(t, r"['’]", "")
    t = F.regexp_replace(t, r"[^\p{L}\p{N}\s]", " ")
    t = F.trim(F.regexp_replace(t, r"\s+", " "))
    return F.filter(F.split(t, " "), lambda w: w != "")


def normalize(df: DataFrame) -> DataFrame:
    return (
        df.filter(F.col("id").isNotNull() & F.col("fullText").isNotNull())
          .withColumn("cleanText", clean_text(F.col("fullText")))
          .withColumn("tickers", extract_tickers(F.col("cleanText")))
          .withColumn("_features", linguistic_features(tokenize(F.col("cleanText"))))
          .select("*", "_features.*")
          .drop("_features")
          .withColumn("postedAt", F.to_timestamp("postedAt", ISO_FMT))
          .withColumn("scrapedAt", F.to_timestamp("scrapedAt", ISO_FMT))
          .withColumn("ingestedAt", F.timestamp_millis("ingestedAt"))
    )
