#!/usr/bin/env bash
# One-time bootstrap for the observability stack.
# Downloads the jmx_prometheus_javaagent jar to
# observability/jmx-exporter/jmx_prometheus_javaagent.jar so the docker
# compose volume mount has something to attach.
#
# Re-runs are safe: skips if the jar is already in place. Override
# JMX_EXPORTER_VERSION if you want a different release.

set -euo pipefail

JMX_EXPORTER_VERSION="${JMX_EXPORTER_VERSION:-1.0.1}"
DEST_DIR="$(cd "$(dirname "$0")/.." && pwd)/observability/jmx-exporter"
DEST="$DEST_DIR/jmx_prometheus_javaagent.jar"
URL="https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/${JMX_EXPORTER_VERSION}/jmx_prometheus_javaagent-${JMX_EXPORTER_VERSION}.jar"

mkdir -p "$DEST_DIR"

if [ -f "$DEST" ] && [ -s "$DEST" ]; then
    echo "$DEST already present (skip)"
    exit 0
fi

echo "Downloading jmx_prometheus_javaagent ${JMX_EXPORTER_VERSION}..."
echo "  $URL"
curl -fsSL "$URL" -o "$DEST"
echo "Saved $DEST ($(wc -c < "$DEST" | tr -d ' ') bytes)"
