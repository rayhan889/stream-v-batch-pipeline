#!/usr/bin/env bash
set -euo pipefail
set -a
source "$(dirname "$0")/../.env"
set +a
: "${KAFKA_BROKER:?KAFKA_BROKER is not set}"
corpus="$1"
[[ -f "$corpus" ]] || { echo "corpus not found: $corpus" >&2; exit 1; }

TOPIC="${TOPIC:-x-stream-test}"
BURST_SIZE="${BURST_SIZE:-20}"
IDLES="${IDLES:-30 55 65 75 90}"
REPS="${REPS:-3}"
WARMUP_WAIT="${WARMUP_WAIT:-20}"
ID_PREFIX="${ID_PREFIX:-test-}"
KAFKA_CONTAINER="${KAFKA_CONTAINER:-kafka}"
KAFKA_BROKER="${KAFKA_BROKER%:*}:9092"

command -v jq >/dev/null || { echo "jq is required" >&2; exit 1; }
[[ -n "${DRY_RUN:-}" ]] || command -v docker >/dev/null || { echo "docker is required" >&2; exit 1; }

read -r -a idles <<< "$IDLES"
total_bursts=$((1 + ${#idles[@]} * REPS))
needed=$((total_bursts * BURST_SIZE))
available=$(wc -l < "$corpus" | tr -d ' ')

if (( available < needed )); then
  echo "corpus has $available lines, needs $needed ($total_bursts bursts x $BURST_SIZE)" >&2
  exit 1
fi

pause() {
  [[ -n "${DRY_RUN:-}" ]] || sleep "$1"
}

produce() {
  if [[ -n "${DRY_RUN:-}" ]]; then
    wc -l | tr -d ' ' | sed 's/^/  dry-run lines: /'
  else
    docker exec -i "$KAFKA_CONTAINER" /opt/kafka/bin/kafka-console-producer.sh \
      --bootstrap-server "$KAFKA_BROKER" --topic "$TOPIC"
  fi
}

send_burst() {
  local index="$1"
  local first=$((index * BURST_SIZE + 1))
  local last=$(((index + 1) * BURST_SIZE))
  sed -n "${first},${last}p" "$corpus" \
    | jq -c --arg prefix "$ID_PREFIX" '.id = $prefix + .id | .ingestedAt = (now * 1000 | floor)' \
    | produce
}

echo "$(date +%T) topic=$TOPIC bursts=$total_bursts burst_size=$BURST_SIZE corpus=$corpus"

send_burst 0
echo "$(date +%T) warm-up burst=0"
pause "$WARMUP_WAIT"

index=1
for idle in "${idles[@]}"; do
  for ((rep = 1; rep <= REPS; rep++)); do
    pause "$idle"
    send_burst "$index"
    echo "$(date +%T) idle=${idle}s rep=${rep} burst=${index}"
    index=$((index + 1))
  done
done

echo "$(date +%T) done"
