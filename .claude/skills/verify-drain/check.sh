#!/bin/bash
# Checks the drain protocol. See SKILL.md in this folder.
#
#   bash .claude/skills/verify-drain/check.sh          every stage
#   bash .claude/skills/verify-drain/check.sh model    TLC on model/Drain.tla
#   bash .claude/skills/verify-drain/check.sh code     the real code
set -u
here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../../.." && pwd)"
cd "$root" || exit 2
log="$(mktemp -d)"
failed=0

covered=(
  model/Drain.tla model/scenarios.tsv
  internal/protocol/node.go internal/protocol/exchange.go internal/protocol/plan.go
  internal/protocol/writes.go internal/protocol/reads.go internal/protocol/receipts.go
  internal/protocol/broken.go
  internal/store/shard.go internal/store/store.go internal/store/lru.go
  internal/phase/phase.go internal/version/version.go
)

coverage() {
  sync="$(sed -n 's/^Sync commit: `\([0-9a-f]*\)`.*/\1/p' "$here/SKILL.md")"
  if ! git rev-parse --git-dir >/dev/null 2>&1; then
    echo "[info] coverage: no git here, so nothing compares this tree with sync commit $sync"
    return
  fi
  changed="$(git diff --name-only "$sync" -- "${covered[@]}" 2>/dev/null)"
  if [ -n "$changed" ]; then
    echo "[stale] these covered files differ from sync commit $sync, so read SKILL.md before you trust a pass:"
    echo "$changed" | sed 's/^/    /'
  else
    echo "[info] coverage: the covered files match sync commit $sync"
  fi
}

stage() {
  local name="$1" began=$SECONDS
  shift
  "$@" >"$log/$name.log" 2>&1
  local code=$?
  if [ "$code" -eq 0 ]; then
    echo "[pass] $name in $((SECONDS - began))s"
  else
    echo "[FAIL] $name in $((SECONDS - began))s, exit $code, log $log/$name.log"
    grep -E '^\[UNEXPECTED\]|^--- FAIL|^    --- FAIL|^ *--- FAIL|seed [0-9]+:|^FAIL|panic:' "$log/$name.log" | head -20 | sed 's/^/    /'
    failed=1
  fi
}

model() {
  TLA2TOOLS="$root/model/tla2tools.jar" bash model/check.sh
}

code_stages() {
  stage store go test -count=1 ./internal/store -run 'Seal|Free|Compare|Receive'
  stage version go test -count=1 ./internal/version
  stage protocol go test -count=1 ./internal/protocol
  stage simulation go test -count=1 -timeout=20m ./internal/simcluster
}

coverage
case "${1:-all}" in
  model) stage model model ;;
  code) code_stages ;;
  all) stage model model; code_stages ;;
  *) sed -n '2,6p' "$0"; exit 2 ;;
esac
if [ "$failed" -ne 0 ]; then
  echo "verify-drain: FAILED"
  exit 1
fi
echo "verify-drain: every stage passed"
