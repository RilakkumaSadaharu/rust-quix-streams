#!/bin/bash
# stop-kafka.sh — Stop local Kafka broker
set -euo pipefail

if [ -f /tmp/kafka.pid ]; then
    PID=$(cat /tmp/kafka.pid)
    if kill -0 ${PID} 2>/dev/null; then
        echo "Stopping Kafka (PID: ${PID})..."
        kill ${PID}
        # Wait for graceful shutdown
        for i in $(seq 1 30); do
            if ! kill -0 ${PID} 2>/dev/null; then
                echo "✅ Kafka stopped after ${i}s"
                rm -f /tmp/kafka.pid
                exit 0
            fi
            sleep 1
        done
        echo "⚠️  Force killing Kafka..."
        kill -9 ${PID} 2>/dev/null || true
    else
        echo "Kafka PID ${PID} is not running"
    fi
    rm -f /tmp/kafka.pid
else
    echo "No /tmp/kafka.pid file found"
    # Try to find and kill any remaining Kafka processes
    PIDS=$(pgrep -f "kafka.Kafka" 2>/dev/null || true)
    if [ -n "${PIDS}" ]; then
        echo "Found stray Kafka processes: ${PIDS}"
        kill ${PIDS} 2>/dev/null || true
    fi
fi
