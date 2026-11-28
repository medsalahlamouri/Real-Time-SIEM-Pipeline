#!/bin/sh
# =====================================================================
#  Injection of test events directly into Kafka
#
#  Tests the processing chain (Kafka → Spark → Cassandra /
#  Elasticsearch → Kibana) without going through ubuntu-srv.
#  The events follow the common schema produced by Logstash.
#
#  Run (from the project directory):
#    docker compose exec kafka sh /tests/inject-test-events.sh
#
#  Expected result: 3 alerts
#    R1 bruteforce_ssh          (6 SSH failures from 192.168.1.40)
#    R2 http_error_spike        (25 HTTP 404 errors on web01)
#    R3 success_after_failures  (successful SSH login of root after the failures)
# =====================================================================
set -e

TOPIC="${KAFKA_TOPIC:-security-logs}"
PRODUCER="/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic ${TOPIC}"
RUN_ID=$(date -u +%s)
FILE=/tmp/test-events-${RUN_ID}.jsonl
: > "${FILE}"

# Reference instant. The SSH failures (-35 s) and the success (-34 s)
# must fall into the same 5-minute window of rule R3
NOW=${RUN_ID}
if [ $(( (NOW - 35) % 300 )) -eq 299 ]; then NOW=$(( NOW - 2 )); fi

# UTC timestamp in ISO 8601 format, N seconds in the past
ts() {
  date -u -d "@$(( NOW - $1 ))" +%Y-%m-%dT%H:%M:%S.000Z
}

# event <n> <offset_s> <source> <host> <service> <type> <username> <ip> <severity> <http_status|null> <message>
event() {
  printf '{"event_id":"test-%s-%s","timestamp":"%s","source":"%s","host":"%s","service":"%s","event_type":"%s","username":"%s","source_ip":"%s","severity":"%s","http_status":%s,"message":"%s"}\n' \
    "${RUN_ID}" "$1" "$(ts "$2")" "$3" "$4" "$5" "$6" "$7" "$8" "$9" "${10}" "${11}" >> "${FILE}"
}

n=0

# --- T1: normal web requests ---
for i in 1 2 3 4 5; do
  n=$((n+1)); event $n 50 linux web01 web http_access unknown 192.168.1.40 info 200 "GET /index.html HTTP/1.1 200"
done

# --- T2 + R2: 25 HTTP 404 errors within one minute ---
i=0
while [ $i -lt 25 ]; do
  i=$((i+1)); n=$((n+1))
  event $n 40 linux web01 web http_error unknown 192.168.1.40 low 404 "GET /missing-page-${i} HTTP/1.1 404"
done

# --- T3 + R1: 6 SSH failures from the same IP ---
for i in 1 2 3 4 5 6; do
  n=$((n+1)); event $n 35 linux web01 ssh auth_failed root 192.168.1.40 medium null "Failed password for root from 192.168.1.40 port 5231${i} ssh2"
done

# --- T4 + R3: successful SSH login of root after the failures ---
n=$((n+1)); event $n 34 linux web01 ssh auth_success root 192.168.1.40 info null "Accepted password for root from 192.168.1.40 port 52320 ssh2"

${PRODUCER} < "${FILE}"
echo "[test] ${n} events sent to topic ${TOPIC} (run ${RUN_ID})"
rm -f "${FILE}"
