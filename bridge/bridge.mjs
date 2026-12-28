import { Kafka, logLevel, CompressionTypes } from "kafkajs";
import { createReadStream, createWriteStream, mkdirSync } from "node:fs";
import { spawn } from "node:child_process";
import { setTimeout as sleep } from "node:timers/promises";

const {
  KAFKA_BROKER = "localhost:9094",
  TOPIC = "x-stream-nvda",
  QUERY,
  XSTREAM_INTERVAL = "15",
  XSTREAM_LANG = "",
  RECORD_PATH = "",
  DATE_START,
  DATE_END,
  REPLAY_FILE = "",
  REPLAY_RATE = "10",
  REPLAY_LOOPS = "1",
} = process.env;

const replayRate = Number(REPLAY_RATE);
const replayLoops = Number(REPLAY_LOOPS);

if (!REPLAY_FILE && !QUERY) throw new Error("query is required");
if (REPLAY_FILE && !(replayRate > 0)) throw new Error("REPLAY_RATE must be > 0");
if (REPLAY_FILE && !(Number.isInteger(replayLoops) && replayLoops > 0))
  throw new Error("REPLAY_LOOPS must be a positive integer");

const kafka = new Kafka({
  clientId: "xstream-bridge",
  brokers: [KAFKA_BROKER],
  logLevel: logLevel.WARN,
});
const producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1 });

let recorder = null;
if (RECORD_PATH && !REPLAY_FILE) {
  mkdirSync(RECORD_PATH, { recursive: true });
  const file = `${RECORD_PATH}/${TOPIC}-${new Date().toISOString().replace(/[:.]/g, "-")}.ndjson`;
  recorder = createWriteStream(file, { flags: "a" });
}

await producer.connect();

function buildArgs(baseQuery) {
  if (!baseQuery) throw new Error("query is required");

  const args = ["search", "-k", baseQuery, "--interval", XSTREAM_INTERVAL];
  if (XSTREAM_LANG) args.push("-l", XSTREAM_LANG);
  if (DATE_START !== undefined) args.push("--since", DATE_START);
  if (DATE_END !== undefined) args.push("--until", DATE_END);

  console.info(`[bridge] xstream args: ${args.join(" ")}`);

  return args;
}

const child = REPLAY_FILE
  ? null
  : spawn("xstream", buildArgs(QUERY), {
      stdio: ["ignore", "pipe", "pipe"],
      env: process.env,
    });

child?.stderr.pipe(process.stderr);

const stats = { received: 0, sent: 0, invalid: 0, duplicate: 0, maxLagMs: 0 };

let shuttingDown = false;
async function shutdown(code = 0) {
  if (shuttingDown) return;
  shuttingDown = true;
  console.error(`[bridge] stats ${JSON.stringify(stats)}`);
  child?.kill("SIGINT");
  recorder?.end();
  await producer.disconnect();
  process.exit(code);
}
process.on("SIGINT", () => shutdown(0));
process.on("SIGTERM", () => shutdown(0));
child?.on("exit", (code) => {
  console.error(`[bridge] xstream exited with code ${code}`);
  void shutdown(code === 0 ? 0 : 1);
});

async function* splitLines(stream) {
  stream.setEncoding("utf8");
  let buffer = "";
  for await (const chunk of stream) {
    buffer += chunk;
    let index;
    while ((index = buffer.indexOf("\n")) !== -1) {
      yield buffer.slice(0, index);
      buffer = buffer.slice(index + 1);
    }
  }
  if (buffer) yield buffer;
}

async function* replayLines(file, rate, loops) {
  const startedAt = Date.now();
  let index = 0;
  for (let loop = 0; loop < loops; loop++) {
    const seen = new Set();
    for await (const line of splitLines(createReadStream(file))) {
      if (!line.trim()) continue;
      const tweet = JSON.parse(line);
      if (seen.has(tweet.id)) {
        stats.duplicate++;
        continue;
      }
      seen.add(tweet.id);
      const dueAt = startedAt + (index * 1000) / rate;
      const delay = dueAt - Date.now();
      if (delay > 0) await sleep(delay);
      stats.maxLagMs = Math.max(stats.maxLagMs, Date.now() - dueAt);
      index++;
      yield loop === 0 ? line : JSON.stringify({ ...tweet, id: `${tweet.id}-r${loop}` });
    }
  }
}

const lines = REPLAY_FILE
  ? replayLines(REPLAY_FILE, replayRate, replayLoops)
  : splitLines(child.stdout);

for await (const line of lines) {
  if (!line.trim()) continue;
  stats.received++;

  const ingestedAt = Date.now(); // t_ingest

  let tweet;
  try {
    tweet = JSON.parse(line);
  } catch {
    stats.invalid++;
    console.error(`[bridge] invalid JSON skipped: ${line.slice(0, 120)}`);
    continue;
  }
  if (!tweet.id || typeof tweet.fullText !== "string") {
    stats.invalid++;
    continue;
  }

  const record = { ...tweet, ingestedAt };
  recorder?.write(JSON.stringify(record) + "\n");

  await producer.send({
    topic: TOPIC,
    compression: CompressionTypes.None,
    messages: [{ key: tweet.id, value: JSON.stringify(record) }],
  });
  stats.sent++;
}

if (REPLAY_FILE) await shutdown(0);
