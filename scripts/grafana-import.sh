#!/usr/bin/env bash
# Idempotent import of the FX dashboards into the local Grafana.
# - Creates (or updates) the "FX Prometheus" datasource pointing at the
#   prometheus-fx container exposed on the host as :9092.
# - Creates (or finds) the "FX Settlement Pipeline" folder.
# - Uploads every grafana/dashboards/*.json into that folder, with overwrite=true
#   so re-runs apply edits cleanly.
#
# Usage:
#   scripts/grafana-import.sh
# Env vars:
#   GRAFANA_URL       (default: http://localhost:3001)
#   GRAFANA_USER      (default: admin)
#   GRAFANA_PASSWORD  (default: from CLAUDE.md global secret; override here)
#   PROM_URL          URL Grafana should use to reach FX Prom
#                     (default http://localhost:9094 -- works for Homebrew Grafana on
#                     the host; use http://host.docker.internal:9094 if Grafana itself
#                     is in Docker)

set -euo pipefail

GRAFANA_URL="${GRAFANA_URL:-http://localhost:3001}"
GRAFANA_USER="${GRAFANA_USER:-admin}"
GRAFANA_PASSWORD="${GRAFANA_PASSWORD:-^Z8)TxGYgDr-FNa4Ya}"
PROM_URL="${PROM_URL:-http://localhost:9094}"
FOLDER_UID="fx-pipeline"
FOLDER_TITLE="FX Settlement Pipeline"
DS_UID="prometheus-fx"
DS_NAME="FX Prometheus"

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DASH_DIR="$ROOT/grafana/dashboards"

if ! command -v jq >/dev/null 2>&1; then
    echo "jq is required (brew install jq)" >&2
    exit 1
fi

api() {
    curl -sS -u "$GRAFANA_USER:$GRAFANA_PASSWORD" -H "Content-Type: application/json" "$@"
}

echo "Grafana: $GRAFANA_URL  (user=$GRAFANA_USER)"

# ------------------------------------------------------------------------
# Datasource: create-or-update by uid
# ------------------------------------------------------------------------
EXISTING_DS_ID=$(api "$GRAFANA_URL/api/datasources/uid/$DS_UID" | jq -r '.id // empty')
DS_BODY=$(jq -n --arg name "$DS_NAME" --arg uid "$DS_UID" --arg url "$PROM_URL" '{
    name:   $name,
    uid:    $uid,
    type:   "prometheus",
    access: "proxy",
    url:    $url,
    isDefault: false,
    jsonData: { httpMethod: "POST", timeInterval: "15s" }
}')

if [ -n "$EXISTING_DS_ID" ]; then
    echo "Datasource \"$DS_NAME\" (uid=$DS_UID) exists -> updating"
    api -X PUT -d "$(jq --argjson id "$EXISTING_DS_ID" '. + {id: $id}' <<<"$DS_BODY")" \
        "$GRAFANA_URL/api/datasources/uid/$DS_UID" \
        | jq -r '"  -> id=" + (.datasource.id|tostring) + " url=" + .datasource.url'
else
    echo "Datasource \"$DS_NAME\" -> creating"
    api -X POST -d "$DS_BODY" "$GRAFANA_URL/api/datasources" \
        | jq -r '"  -> id=" + (.datasource.id|tostring) + " uid=" + .datasource.uid'
fi

# ------------------------------------------------------------------------
# Folder: create or find by uid
# ------------------------------------------------------------------------
EXISTING_FOLDER=$(api "$GRAFANA_URL/api/folders/$FOLDER_UID" | jq -r '.id // empty')
if [ -z "$EXISTING_FOLDER" ]; then
    echo "Folder \"$FOLDER_TITLE\" -> creating"
    api -X POST -d "$(jq -n --arg uid "$FOLDER_UID" --arg t "$FOLDER_TITLE" '{uid:$uid, title:$t}')" \
        "$GRAFANA_URL/api/folders" >/dev/null
else
    echo "Folder \"$FOLDER_TITLE\" exists (skip create)"
fi

# ------------------------------------------------------------------------
# Dashboards: upload each JSON with overwrite=true
# ------------------------------------------------------------------------
shopt -s nullglob
files=("$DASH_DIR"/*.json)
if [ ${#files[@]} -eq 0 ]; then
    echo "No dashboards in $DASH_DIR" >&2
    exit 1
fi

for f in "${files[@]}"; do
    name=$(basename "$f")
    body=$(jq --slurpfile dash "$f" --arg fuid "$FOLDER_UID" -n '{
        dashboard: ($dash[0] | .id = null),
        folderUid: $fuid,
        overwrite: true,
        message:   "imported by scripts/grafana-import.sh"
    }')
    result=$(api -X POST -d "$body" "$GRAFANA_URL/api/dashboards/db")
    status=$(jq -r '.status // .message' <<<"$result")
    url=$(jq -r '.url // empty' <<<"$result")
    echo "  $name -> $status${url:+  ($GRAFANA_URL$url)}"
done
