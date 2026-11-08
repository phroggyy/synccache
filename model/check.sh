#!/bin/bash
# Checks the scenarios in scenarios.tsv with TLC and fails on any verdict that
# differs from the expected one. Rows named slow-* run only with SLOW=1.
# Set TLA2TOOLS to model/tla2tools.jar, which is tla2tools.jar v1.8.0
# (sha256 e20447644bfabd29d6bd0fc2c0eb1473fb301c1a0e4dfe1961938ce5a191edbf).
set -u
here="$(cd "$(dirname "$0")" && pwd)"
jar="${TLA2TOOLS:?set TLA2TOOLS to the path of tla2tools.jar}"
jardir="$(cd "$(dirname "$jar")" && pwd)" || { echo "no such directory for TLA2TOOLS: $jar" >&2; exit 2; }
jar="$jardir/$(basename "$jar")"
work="$(mktemp -d)"
failed=0

run() {
  local name="$1" check="$2" constants="$3"
  local dir="$work/$name-${check##* }"
  mkdir -p "$dir"
  cp "$here/Drain.tla" "$dir/"
  {
    echo "SPECIFICATION Spec"
    echo "$check"
    echo "CONSTANTS"
    tr ' ' '\n' <<<"$constants"
  } >"$dir/Drain.cfg"
  (cd "$dir" && java -XX:+UseParallelGC -cp "$jar" tlc2.TLC -workers auto -deadlock -cleanup Drain.tla >tlc.log 2>&1)
  if grep -q 'Invariant .* is violated' "$dir/tlc.log"; then
    echo violated
  elif grep -q 'Temporal propert.* violated' "$dir/tlc.log"; then
    echo violated
  elif grep -q 'Model checking completed. No error has been found' "$dir/tlc.log"; then
    echo holds
  else
    echo error
  fi
}

while IFS=$'\t' read -r name check expected constants; do
  [ "$name" = name ] && continue
  case "$name" in slow-*) [ -n "${SLOW:-}" ] || continue ;; esac
  flags="ExitWithoutAck=FALSE AckWhileDraining=FALSE WriteDuringDrain=FALSE GateOnSnapshot=FALSE PeersNeverAck=FALSE StrayRelease=FALSE UpwardOnly=FALSE VoidReceipts=FALSE SealedRelease=FALSE SealedHolderAcks=FALSE SealedHolderWrites=FALSE DrainRefusesInbound=FALSE Eviction=FALSE EvictionStampedNow=FALSE Deletes=FALSE HandoffDropsDelete=FALSE"
  for override in $constants; do
    key="${override%%=*}"
    flags="$(tr ' ' '\n' <<<"$flags" | grep -v "^$key=" | tr '\n' ' ')"
  done
  all="$constants $flags"
  case "$check" in
    NoLoss|NoDeleteLoss|NoFullRollout|NoRolloutWithRelease|NoNewerWriteAfterEviction|NoDeleteUnderEntryAfterRollout) directive="INVARIANT $check" ;;
    *) directive="PROPERTY $check" ;;
  esac
  got="$(run "$name" "$directive" "$(echo $all)")"
  dir="$work/$name-$check"
  states="$(grep -Eo '[0-9,]+ distinct states found' "$dir/tlc.log" | tail -1 | cut -d' ' -f1)"
  mark=ok
  if [ "$got" != "$expected" ]; then
    mark=UNEXPECTED
    failed=1
  fi
  printf '[%s] %s: %s %s, %s states\n' "$mark" "$name" "$check" "$got" "${states:-?}"
  if [ "$got" = violated ]; then
    grep -E '^State [0-9]+:' "$dir/tlc.log" | sed -E 's/^State ([0-9]+): <([A-Za-z]+).*/    \1. \2/' | tr '\n' ' '
    echo
  fi
done <"$here/scenarios.tsv"
echo "logs: $work"
exit $failed
