#!/bin/sh
# =====================================================================
#  Elasticsearch index templates (elasticsearch-init job)
#  A template automatically applies the mapping to the security-events
#  and security-alerts indices as soon as Spark creates them.
# =====================================================================
set -e

ES_URL="${ES_URL:-http://elasticsearch:9200}"

for file in /init/templates/*.json; do
  name=$(basename "$file" .json)
  echo "[elasticsearch-init] Template ${name}"
  code=$(curl -s -o /tmp/response.json -w "%{http_code}" \
    -X PUT "${ES_URL}/_index_template/${name}" \
    -H "Content-Type: application/json" \
    --data-binary "@${file}")
  cat /tmp/response.json; echo
  if [ "$code" != "200" ]; then
    echo "[elasticsearch-init] ERROR: HTTP ${code} for ${name}"
    exit 1
  fi
done

echo "[elasticsearch-init] Installed templates:"
curl -s "${ES_URL}/_index_template/security-*?filter_path=index_templates.name"
echo
echo "[elasticsearch-init] Done."
