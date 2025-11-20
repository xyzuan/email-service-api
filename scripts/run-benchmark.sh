#!/usr/bin/env bash
# Full benchmark: bring up the stack, build, run the orchestrator, tear down.
# Usage: pnpm benchmark   (or: bash scripts/run-benchmark.sh)
set -euo pipefail
cd "$(dirname "$0")/.."

echo "==> Building TypeScript"
pnpm build

echo "==> Starting stack (Redis + Mailpit)"
pnpm docker:up
# wait for healthchecks
for _ in $(seq 1 30); do
  if curl -sf http://127.0.0.1:8025/api/v1/messages >/dev/null 2>&1; then break; fi
  sleep 1
done

echo "==> Running benchmark orchestrator"
node dist/admin/benchmark.js
rc=$?

echo "==> Tearing down stack"
pnpm docker:down >/dev/null 2>&1 || true

exit $rc
