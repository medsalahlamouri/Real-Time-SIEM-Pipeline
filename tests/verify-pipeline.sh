#!/bin/sh
# =====================================================================
#  End-to-end test of the pipeline
#
#  1. checks that the services are running and the Spark job is active
#  2. injects the 37 test events into Kafka
#  3. waits for the 3 alerts in Elasticsearch, then in Cassandra
#
#  Prerequisites: "docker compose up -d" completed and the Spark job
#  started (interactive or "auto" profile).
#
#  Run from the project directory (Git Bash, WSL, Linux, macOS):
#    sh tests/verify-pipeline.sh
#  Exit code: 0 when the 3 alerts are found, 1 otherwise.
# =====================================================================
set -u

# Git Bash: do not convert Linux paths (/opt/...) into Windows paths
export MSYS_NO_PATHCONV=1

MAX_WAIT=${MAX_WAIT:-120}
EXPECTED_RULES="bruteforce_ssh http_error_spike success_after_failures"

ok()    { echo "  [OK]     $*"; }
fail()  { echo "  [ERROR]  $*"; exit 1; }
step()  { echo; echo "== $*"; }

# ---------------------------------------------------------------------
step "1. Services"
for service in kafka logstash spark-master spark-worker1 spark-worker2 \
               cassandra1 cassandra2 cassandra3 elasticsearch kibana; do
  if docker compose ps --status running --services 2>/dev/null | grep -qx "${service}"; then
    ok "${service}"
  else
    fail "${service} is not running (docker compose up -d)"
  fi
done

jobs=$(docker compose exec -T spark-master python3 -c "
import json, urllib.request
state = json.load(urllib.request.urlopen('http://localhost:8080/json/', timeout=5))
print(sum(1 for a in state.get('activeapps', []) if a.get('name') == 'security-logs-detection'))
" 2>/dev/null | tr -d '\r')
if [ "${jobs:-0}" -ge 1 ] 2>/dev/null; then
  ok "Spark detection job running"
else
  fail "no Spark job running: start detection.py (see docs/deployment.md)"
fi

# ---------------------------------------------------------------------
step "2. Test event injection"
# Time taken from a container: on Windows, the WSL clock may drift from
# the Windows clock
start=$(docker compose exec -T kafka date -u +%s | tr -dc '0-9')
docker compose exec -T kafka sh /tests/inject-test-events.sh || fail "injection failed"

# ---------------------------------------------------------------------
step "3. Alerts in Elasticsearch (waiting up to ${MAX_WAIT} s)"
# Only alerts written or updated after the injection (last_updated) with
# a recent window (window_end) count: an alert from a previous run cannot
# distort the test
query="{\"size\":0,\"query\":{\"bool\":{\"filter\":[{\"term\":{\"host\":\"web01\"}},{\"range\":{\"last_updated\":{\"gte\":$(( start * 1000 ))}}},{\"range\":{\"window_end\":{\"gte\":\"now-6m\"}}}]}},\"aggs\":{\"rules\":{\"terms\":{\"field\":\"rule\"}}}}"
found=""
waited=0
while :; do
  response=$(docker compose exec -T elasticsearch curl -s -H "Content-Type: application/json" \
    "http://localhost:9200/security-alerts/_search" -d "${query}" 2>/dev/null)
  found=$(echo "${response}" | grep -o '"key":"[a-z_]*"' | cut -d'"' -f4 | sort -u | tr '\n' ' ')
  missing=""
  for r in ${EXPECTED_RULES}; do
    echo " ${found} " | grep -q " ${r} " || missing="${missing} ${r}"
  done
  [ -z "${missing}" ] && break
  waited=$(( waited + 5 ))
  if [ "${waited}" -ge "${MAX_WAIT}" ]; then
    fail "alerts missing after ${MAX_WAIT} s:${missing}"
  fi
  sleep 5
done
ok "3 alerts indexed (waited ${waited} s): ${found}"

# ---------------------------------------------------------------------
step "4. Alerts in Cassandra (QUORUM read)"
alerts=$(docker compose exec -T cassandra1 cqlsh -e \
  "CONSISTENCY QUORUM; SELECT rule FROM security.alerts_by_day WHERE day = toDate(now()) AND alert_time >= '$(date -u -d "@$(( start - 600 ))" '+%Y-%m-%d %H:%M:%S+0000' 2>/dev/null || date -u '+%Y-%m-%d 00:00:00+0000')';" 2>/dev/null)
for r in ${EXPECTED_RULES}; do
  echo "${alerts}" | grep -q "${r}" || fail "rule ${r} missing from security.alerts_by_day"
done
ok "3 rules present in security.alerts_by_day"

step "Result: pipeline working end to end"
echo "  Kibana: http://localhost:5601/app/dashboards#/view/security-overview"
