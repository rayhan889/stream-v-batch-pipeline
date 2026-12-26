import json
import logging
from pathlib import Path

from pyspark.sql.streaming.listener import StreamingQueryListener

class MetricsListener(StreamingQueryListener):
    def __init__(self, path: str):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self._f = open(path, "a", buffering=1)
        self._ready = False

    def _flag_ready(self):
        if self._ready:
            return
        self._ready = True
        logging.info("Spark ready: first trigger done, start offsets resolved.")

    def onQueryStarted(self, _):
        logging.info("Query started: resolving start offsets.")

    def onQueryProgress(self, event):
        self._flag_ready()
        p = event.progress
        self._f.write(json.dumps({
            "batchId": p.batchId,
            "timestamp": p.timestamp,
            "numInputRows": p.numInputRows,
            "processedRowsPerSecond": p.processedRowsPerSecond,
            "durationMs": dict(p.durationMs),
        }) + "\n")

    def onQueryIdle(self, _):
        self._flag_ready()

    def onQueryTerminated(self, _):
        self._f.close()

