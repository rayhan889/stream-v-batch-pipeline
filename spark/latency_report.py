import os

import pandas as pd
from pymongo import MongoClient

TOPIC = os.getenv("TOPIC", "x-stream-nvda")
WARMUP_S = float(os.getenv("WARMUP_S", "0"))
db = MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27017")).thesis

tweets = pd.DataFrame(db.tweets_stream.find(
    {"ticker": TOPIC.rsplit("-", 1)[-1].upper()},
    {"batchId": 1, "ingestedAt": 1, "kafkaTs": 1}))
batches = pd.DataFrame(db.batch_metrics.find({"topic": TOPIC}))

df = tweets.merge(batches[["batchId", "batchStartedAt", "sinkCommittedAt"]], on="batchId")
df = df[df.batchId > df.batchId.min()].copy()
to_s = lambda s: pd.to_datetime(s, utc=True).astype("int64") / 1e9

ingested_s = to_s(df.ingestedAt)
df = df[ingested_s >= ingested_s.min() + WARMUP_S].copy()

df["e2e_ms"] = (df.sinkCommittedAt - to_s(df.ingestedAt)) * 1000
df["broker_ms"] = (to_s(df.kafkaTs) - to_s(df.ingestedAt)) * 1000
df["wait_ms"] = (df.batchStartedAt - to_s(df.kafkaTs)) * 1000
df["proc_ms"] = (df.sinkCommittedAt - df.batchStartedAt) * 1000

q = [0.5, 0.9, 0.95, 0.99]
cols = ["e2e_ms", "broker_ms", "wait_ms", "proc_ms"]


def report(frame: pd.DataFrame, label: str) -> None:
    print(f"\n{label}: n = {len(frame)} records, {frame.batchId.nunique()} batches")
    print(frame[cols].quantile(q).round(1))
    print("min ms:", frame[cols].min().round(1).to_dict())
    print("max |sum - e2e| ms:",
          (frame.broker_ms + frame.wait_ms + frame.proc_ms - frame.e2e_ms).abs().max().round(3))


mid = df.batchId.median()
report(df, "all")
report(df[df.batchId <= mid], "first half")
report(df[df.batchId > mid], "second half")