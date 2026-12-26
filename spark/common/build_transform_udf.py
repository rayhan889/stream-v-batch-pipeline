import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.pandas.functions import pandas_udf
from pyspark.sql.types import DoubleType
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

from common.normalize import normalize


def build_transform_udf(spark: SparkSession):
    analyzer_bc = spark.sparkContext.broadcast(SentimentIntensityAnalyzer())

    def compound_batch(texts: pd.Series) -> pd.Series:
        analyzer = analyzer_bc.value
        return texts.fillna("").map(lambda t: analyzer.polarity_scores(t)["compound"])

    return pandas_udf(compound_batch, DoubleType())  # type: ignore


def transform(df: DataFrame, sentiment_udf) -> DataFrame:
    scored = normalize(df).withColumn("sentiment", sentiment_udf(F.col("cleanText")))
    return scored.withColumn(
        "label",
        F.when(F.col("sentiment") >= 0.05, "positive")
         .when(F.col("sentiment") <= -0.05, "negative")
         .otherwise("neutral"),
    )
