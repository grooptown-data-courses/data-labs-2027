#!/usr/bin/env bash
# Pair task (data-mesh-2027 slide 78). Needs: datacontract-cli[duckdb] 1.2.x (Python >= 3.10) and Docker.
# Usage: ./run.sh [contract.yaml] [policy.rego]   (defaults: the student files)
set -u
cd "$(dirname "$0")"
C="${1:-delivery_events.odcs.yaml}"; P="${2:-publish.rego}"
echo "== 1. ODCS schema:";            datacontract lint "$C" | tail -1
echo "== 2. data, Monday file:";      datacontract test --server local  "$C" | grep -E "🟢|🔴|^[0-9]+\)"
echo "== 3. data, Friday file:";      datacontract test --server friday "$C" | grep -E "🟢|🔴|^[0-9]+\)"
echo "== 4. global policy (OPA):"
docker run --rm -v "$PWD:/p:ro" openpolicyagent/opa:1.22.4 eval -f pretty -d "/p/$P" -i "/p/$C" 'data.mesh.publish.deny'
