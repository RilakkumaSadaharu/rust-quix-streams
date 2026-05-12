#!/bin/bash
# start-kafka.sh — Start Kafka in KRaft mode for local testing
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
KAFKA_HOME="/home/sadaharu/Downloads/kafka_2.13-4.2.0"
JAVA_HOME="/home/sadaharu/Downloads/jdk-17.0.18+8"
LOG_DIR="/tmp/kraft-combined-logs"

export JAVA_HOME
export PATH="${JAVA_HOME}/bin:${KAFKA_HOME}/bin:$PATH"

echo "=== Kafka Local Startup ==="
echo "JAVA_HOME: $JAVA_HOME"
echo "KAFKA_HOME: $KAFKA_HOME"
echo ""

# ─── 1. Format storage (idempotent: skip if already formatted) ──
if [ -f "${LOG_DIR}/meta.properties" ]; then
    echo "[1/3] Storage already formatted — skipping"
else
    echo "[1/3] Formatting KRaft storage..."
    CLUSTER_ID=$(${KAFKA_HOME}/bin/kafka-storage.sh random-uuid)
    echo "  Cluster ID: ${CLUSTER_ID}"
    ${KAFKA_HOME}/bin/kafka-storage.sh format \
        -t "${CLUSTER_ID}" \
        -c "${KAFKA_HOME}/config/server.properties" \
        --ignore-formatted 2>&1 | tail -3
fi

# ─── 2. Start Kafka ─────────────────────────────────────────
echo "[2/3] Starting Kafka broker..."
nohup ${KAFKA_HOME}/bin/kafka-server-start.sh \
    "${KAFKA_HOME}/config/server.properties" \
    > /tmp/kafka-broker.log 2>&1 &
KAFKA_PID=$!
echo "  PID: ${KAFKA_PID}"
echo "${KAFKA_PID}" > /tmp/kafka.pid

# ─── 3. Wait for Kafka to be ready ───────────────────────────
echo "[3/3] Waiting for Kafka to become ready..."
for i in $(seq 1 60); do
    if echo "dump" | nc -z localhost 9092 2>/dev/null; then
        echo "  ✅ Kafka is ready (port 9092 open after ${i}s)"
        exit 0
    fi
    # Alternative: use kafka-metadata-quorum to check
    if ${KAFKA_HOME}/bin/kafka-metadata-quorum.sh \
        --bootstrap-server localhost:9092 \
        describe --replication 2>/dev/null | grep -q "LeaderId"; then
        echo "  ✅ Kafka is ready (metadata quorum after ${i}s)"
        exit 0
    fi
    sleep 1
done

# Still check if the process is running
if kill -0 ${KAFKA_PID} 2>/dev/null; then
    echo "  ⚠️  Kafka process is running but port check timed out. Proceeding anyway..."
    exit 0
else
    echo "  ❌ Kafka failed to start. Check /tmp/kafka-broker.log"
    exit 1
fi
