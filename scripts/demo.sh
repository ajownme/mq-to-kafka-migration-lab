#!/usr/bin/env bash
# Two-minute replay-mode demo (no Docker, no API key). Good for a terminal recording (B9):
#   asciinema rec -c scripts/demo.sh demo.cast
# Every number it prints comes from the commands themselves.
set -euo pipefail
cd "$(dirname "$0")/.."
TL=${TRIAGE_LAB:-triage-lab}
step() { printf '\n\033[1m== %s\033[0m\n' "$1"; sleep "${DEMO_PAUSE:-2}"; }

step "1. Generate the 11 incident snapshots (synthetic, deterministic)"
$TL gen-snapshots >/dev/null && ls snapshots

step "2. A threshold-and-runbook bot: right-sounding labels, dangerous actions"
$TL eval --agent naive --only S05-A S05-B S06-A S10-A

step "3. The rules agent on the incidents it was written for"
$TL eval --agent rules --only S01 S02 S03 S04 S05-A S05-B

step "3b. Same agent on telemetry recorded from the live Docker stack"
$TL eval --agent rules --snapshots snapshots-live --only S01 S03 S10-A S10-B

step "3c. rules-v2: two rules rewritten from what the live run showed"
$TL eval --agent rules-v2 --snapshots snapshots-live --only S01 S03 S10-A S10-B

step "4. ...and on held-out ones it was not (the honest number)"
$TL eval --agent rules --only S06-A S06-B S08 S10-A S10-B

step "5. Accuracy, crying-wolf rate and misses, in-sample vs held-out"
for a in naive rules rules-v2; do $TL eval --agent $a >/dev/null; $TL eval --agent $a --snapshots snapshots-live --label live >/dev/null; done
$TL report | sed -n '/## Summary/,/^false_positive/p'

step "6. Graduated autonomy: may a machine replay the dead letters? (dry run)"
$TL autonomy-demo
