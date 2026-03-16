#!/usr/bin/env bash
set -euo pipefail

MANIFEST="k8s/data-plane-statefulset.yaml"

if [[ ! -f "$MANIFEST" ]]; then
  echo "Manifest not found: $MANIFEST" >&2
  exit 1
fi

check_contains() {
  local expected="$1"
  if ! grep -Fq -- "$expected" "$MANIFEST"; then
    echo "Missing expected entry in $MANIFEST: $expected" >&2
    exit 1
  fi
}

check_contains "initContainers:"
check_contains "name: wait-control-plane"
check_contains "http://control-plane:8080/health"
check_contains "name: wait-kafka"
check_contains "nc -z kafka 9092"
check_contains "name: wait-greenplum"
check_contains "nc -z greenplum 5432"
check_contains "name: MAX_BUFFER_SECONDS"
check_contains "name: METRICS_PORT"
check_contains "name: DLQ_TOPIC"
check_contains "name: JAVA_TOOL_OPTIONS"
check_contains "-XX:+UseG1GC"

echo "InitContainer checks passed for $MANIFEST"
