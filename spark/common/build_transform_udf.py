from functools import lru_cache

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.pandas.functions import pandas_udf
from pyspark.sql.types import DoubleType
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

from common.normalize import normalize

@lru_cache(maxsize=1)
def _analyzer() -> SentimentIntensityAnalyzer:
    return SentimentIntensityAnalyzer()


def _compound_batch(texts: pd.Series) -> pd.Series:
    analyzer = _analyzer()
    return texts.fillna("").map(lambda t: analyzer.polarity_scores(t)["compound"])


vader_compound = pandas_udf(_compound_batch, DoubleType()) # type: ignore

def build_transform_udf(df: DataFrame) -> DataFrame:
    scored = normalize(df).withColumn("sentiment", vader_compound(F.col("cleanText")))
    return scored.withColumn(
        "label",
        F.when(F.col("sentiment") >= 0.05, "positive")
         .when(F.col("sentiment") <= -0.05, "negative")
         .otherwise("neutral"),
    )
