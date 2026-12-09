from pyspark.sql.types import StructType, StructField, StringType, LongType

TWEET_SCHEMA = StructType([
    StructField("id", StringType(), False),
    StructField("conversationId", StringType()),
    StructField("fullText", StringType()),
    StructField("authorHandle", StringType()),
    StructField("authorName", StringType()),
    StructField("likeCount", LongType()),
    StructField("replyCount", LongType()),
    StructField("retweetCount", LongType()),
    StructField("tweetUrl", StringType()),
    StructField("postedAt", StringType()),
    StructField("scrapedAt", StringType()),
    StructField("ingestedAt", LongType()),
])