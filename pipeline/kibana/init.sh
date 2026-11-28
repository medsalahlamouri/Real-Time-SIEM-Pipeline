#!/bin/sh
# =====================================================================
#  Kibana provisioning (kibana-init job)
#    1. Data views: which index to read, which field is the time axis
#    2. Saved searches (Discover): selected columns
#    3. "Security Overview" dashboard (dashboard.ndjson)
#
#  The script can be re-run safely: every object is overwritten.
#  After editing the dashboard in the UI, export it:
#    Stack Management → Saved objects → select the dashboard
#    → Export (with related objects) → replace pipeline/kibana/dashboard.ndjson
# =====================================================================
set -e

KIBANA_URL="${KIBANA_URL:-http://kibana:5601}"

create_data_view() {
  id="$1"; title="$2"; name="$3"; time_field="$4"
  echo "[kibana-init] Data view ${name} (${title})"
  code=$(curl -s -o /tmp/response.json -w "%{http_code}" \
    -X POST "${KIBANA_URL}/api/data_views/data_view" \
    -H "kbn-xsrf: true" -H "Content-Type: application/json" \
    -d "{\"override\": true, \"data_view\": {\"id\": \"${id}\", \"title\": \"${title}\", \"name\": \"${name}\", \"timeFieldName\": \"${time_field}\"}}")
  if [ "$code" != "200" ]; then
    cat /tmp/response.json; echo
    echo "[kibana-init] ERROR: HTTP ${code}"
    exit 1
  fi
}

create_data_view "security-events" "security-events*" "Security events" "timestamp"
create_data_view "security-alerts" "security-alerts*" "Security alerts" "alert_time"

# Saved search: selected columns, last 24 hours,
# automatic refresh every 10 seconds
# create_search <id> <data view> <time field> <JSON columns> <KQL filter> <title>
create_search() {
  id="$1"; view="$2"; time_field="$3"; columns="$4"; query="$5"; title="$6"
  echo "[kibana-init] Saved search ${title}"
  cat > /tmp/search.json <<EOF
{
  "attributes": {
    "title": "${title}",
    "description": "",
    "columns": ${columns},
    "sort": [["${time_field}", "desc"]],
    "timeRestore": true,
    "timeRange": { "from": "now-24h", "to": "now" },
    "refreshInterval": { "pause": false, "value": 10000 },
    "kibanaSavedObjectMeta": {
      "searchSourceJSON": "{\"query\":{\"language\":\"kuery\",\"query\":\"${query}\"},\"filter\":[],\"indexRefName\":\"kibanaSavedObjectMeta.searchSourceJSON.index\"}"
    }
  },
  "references": [
    { "name": "kibanaSavedObjectMeta.searchSourceJSON.index", "type": "index-pattern", "id": "${view}" }
  ]
}
EOF
  code=$(curl -s -o /tmp/response.json -w "%{http_code}" \
    -X POST "${KIBANA_URL}/api/saved_objects/search/${id}?overwrite=true" \
    -H "kbn-xsrf: true" -H "Content-Type: application/json" \
    --data-binary @/tmp/search.json)
  if [ "$code" != "200" ]; then
    cat /tmp/response.json; echo
    echo "[kibana-init] ERROR: HTTP ${code}"
    exit 1
  fi
}

create_search "alerts-overview" "security-alerts" "alert_time" \
  '["rule","severity","source_ips","usernames","host","event_count","description"]' \
  "" "1 - Alerts (attackers)"
create_search "ssh-logins" "security-events" "timestamp" \
  '["event_type","username","source_ip","host","severity"]' \
  "service : ssh and event_type : (auth_failed or invalid_user or auth_success)" "2 - SSH (logins)"
create_search "nginx-requests" "security-events" "timestamp" \
  '["event_type","source_ip","http_status","host","severity","message"]' \
  "service : web" "3 - Nginx (web requests)"

# Dashboard: import of the Kibana export file (NDJSON format)
echo "[kibana-init] Dashboard (dashboard.ndjson)"
code=$(curl -s -o /tmp/response.json -w "%{http_code}" \
  -X POST "${KIBANA_URL}/api/saved_objects/_import?overwrite=true" \
  -H "kbn-xsrf: true" \
  --form file=@/init/dashboard.ndjson)
# HTTP 200 is not enough: the import returns "success":false when an object is rejected
if [ "$code" != "200" ] || ! grep -q '"success":true' /tmp/response.json; then
  cat /tmp/response.json; echo
  echo "[kibana-init] ERROR while importing the dashboard (HTTP ${code})"
  exit 1
fi

echo "[kibana-init] Done: ${KIBANA_URL%/}/app/dashboards#/view/security-overview"
