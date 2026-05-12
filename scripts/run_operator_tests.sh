#!/bin/bash
# run_operator_tests.sh — Start Kafka, run DataFrame operator tests, stop Kafka
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
KAFKA_HOME="/home/sadaharu/Downloads/kafka_2.13-4.2.0"
JAVA_HOME="/home/sadaharu/Downloads/jdk-17.0.18+8"

export JAVA_HOME

RED='\033[0;31m'
GREEN='\033[0;32m'
CYAN='\033[0;36m'
NC='\033[0m'

ISSUES_FILE="${SCRIPT_DIR}/kafka-pitfalls.md"

echo -e "${CYAN}"
echo "╔══════════════════════════════════════════════╗"
echo "║  Quix Streams — DataFrame Operator Tests    ║"
echo "╚══════════════════════════════════════════════╝"
echo -e "${NC}"

# ─── Step 1: Start Kafka ───────────────────────────────────
echo -e "\n${CYAN}[1/4] Starting Kafka...${NC}"
bash "${SCRIPT_DIR}/start-kafka.sh"

# Give Kafka a moment to fully stabilize
sleep 3

# Verify Kafka is responding
if ! ${KAFKA_HOME}/bin/kafka-metadata-quorum.sh \
    --bootstrap-server localhost:9092 \
    describe --replication 2>/dev/null | grep -q "LeaderId"; then
    echo -e "${RED}❌ Kafka failed to start. Check /tmp/kafka-broker.log${NC}"
    exit 1
fi
echo -e "${GREEN}✅ Kafka is running${NC}"

# ─── Step 2: Build tests ───────────────────────────────────
echo -e "\n${CYAN}[2/4] Building operator tests...${NC}"
cd "${PROJECT_DIR}"
cargo build --example operator_tests 2>&1 | tail -5
echo -e "${GREEN}✅ Build complete${NC}"

# ─── Step 3: Run tests ─────────────────────────────────────
echo -e "\n${CYAN}[3/4] Running operator tests...${NC}"
cd "${PROJECT_DIR}"
set +e
cargo run --example operator_tests 2>&1
TEST_EXIT=$?
set -e

# ─── Step 4: Stop Kafka ────────────────────────────────────
echo -e "\n${CYAN}[4/4] Stopping Kafka...${NC}"
bash "${SCRIPT_DIR}/stop-kafka.sh"

# ─── Summary ───────────────────────────────────────────────
echo ""
if [ ${TEST_EXIT} -eq 0 ]; then
    echo -e "${GREEN}╔══════════════════════════════════════════════╗${NC}"
    echo -e "${GREEN}║  ✅ ALL TESTS PASSED                        ║${NC}"
    echo -e "${GREEN}╚══════════════════════════════════════════════╝${NC}"
else
    echo -e "${RED}╔══════════════════════════════════════════════╗${NC}"
    echo -e "${RED}║  ❌ SOME TESTS FAILED (exit: ${TEST_EXIT})            ║${NC}"
    echo -e "${RED}╚══════════════════════════════════════════════╝${NC}"

    echo -e "\n${CYAN}─── Troubleshooting ───${NC}"
    echo "  • Check Kafka logs:        tail -100 /tmp/kafka-broker.log"
    echo "  • Check server logs:       tail -100 ${KAFKA_HOME}/logs/server.log"
    echo "  • List running topics:     ${KAFKA_HOME}/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list"
    echo "  • Check consumer groups:   ${KAFKA_HOME}/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list"
    echo ""
    echo "Common pitfalls: cat ${SCRIPT_DIR}/kafka-pitfalls.md"
fi

exit ${TEST_EXIT}
