#!/usr/bin/env bash
# Check the shipped alert rules and run their unit tests with promtool, from PATH when it is
# installed and from the pinned Prometheus image otherwise.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../monitoring"
image="prom/prometheus:v3.7.3"

if command -v promtool >/dev/null 2>&1; then
  promtool=(promtool)
else
  promtool=(docker run --rm -v "$PWD:/rules:ro" -w /rules --entrypoint promtool "$image")
fi

"${promtool[@]}" check rules rustcdc_slo_alerts.yml
"${promtool[@]}" test rules rustcdc_slo_alerts_test.yml
