#!/usr/bin/env bash
# Runs the fault schedule for several control settings, with the agents replaced by the scripted injector.
#   ./scripts/ablation.sh [repeats] [controls...]
set -euo pipefail
cd "$(dirname "$0")/.."
repeats=${1:-1}; shift || true
variants=("$@"); [ ${#variants[@]} -gt 0 ] || variants=(0000 1000 0100 0010 1110 1101 1111)
set -a; . ./.env; set +a
export ALLOW_REDUCED_CONTROLS=true GRACE=PT10S REPAIR_INTERVAL=PT10S
export LEDGER_DSN="postgresql://ledger_admin:$DB_ADMIN_PASSWORD@localhost:5432/ledger"
trap './scripts/compose.sh start planner-agent validation-agent risk-agent' EXIT
./scripts/compose.sh stop planner-agent validation-agent risk-agent

for run in $(seq "$repeats"); do
  # Random order, so warm-up effects do not always favour the same variant.
  for controls in $(printf '%s\n' "${variants[@]}" | shuf); do
    CONTROLS=$controls ./scripts/compose.sh up -d --no-deps commit-gateway reconciliation-service
    sleep 30
    python -m evaluation.live --controls "$controls" --timeout 120
    mv "evaluation/results/live_$controls.csv" "evaluation/results/live_${controls}_run$run.csv"
  done
done
CONTROLS=1111 ALLOW_REDUCED_CONTROLS=false ./scripts/compose.sh up -d --no-deps commit-gateway reconciliation-service
