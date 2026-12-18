#!/usr/bin/env bash
#
# selftest-summary — prove the runner's closing verdict says what the run proved.
#
# Runs .vibeforge/gate.sh (or the runner named by VF_SELFTEST_RUNNER) against
# throwaway manifests and asserts the final verdict line:
#   - zero skips            -> "every declared check ... ran and passed", exit 0
#   - skips + ALLOW_SKIP=1  -> "PASSED WITH ACCEPTED GAPS", names the skipped ids,
#                              never claims every check ran, exit 0
#   - skips, no ALLOW_SKIP  -> "GATE INCOMPLETE", exit 2 (unchanged)
#
# Exit codes: 0 all assertions held, 1 an assertion failed.

set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RUNNER="${VF_SELFTEST_RUNNER:-$HERE/gate.sh}"
[ -x "$RUNNER" ] || { echo "selftest: runner not executable: $RUNNER" >&2; exit 1; }

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

cat > "$TMP/clean.yaml" <<'YAML'
meta:
  name: selftest-clean
checks:
  - id: ok-one
    stage: push
    run: |
      true
  - id: ok-two
    stage: push
    run: |
      true
YAML

cat > "$TMP/gappy.yaml" <<'YAML'
meta:
  name: selftest-gappy
checks:
  - id: ok-one
    stage: push
    run: |
      true
  - id: needs-missing-a
    stage: push
    needs: vf-selftest-no-such-tool-a
    run: |
      true
  - id: needs-missing-b
    stage: push
    needs: vf-selftest-no-such-tool-b
    run: |
      true
YAML

fails=0
check() { # description, condition-result(0=ok)
  if [ "$2" -eq 0 ]; then printf '  ok    %s\n' "$1"; else printf '  FAIL  %s\n' "$1"; fails=$((fails + 1)); fi
}

# run <manifest> <allow_skip> -> OUT, RC
run() {
  OUT="$(env -u VF_PUSH_UPDATES -u VF_PUSH_REMOTE -u VF_PUSH_URL -u VF_OUTGOING -u VF_OUTGOING_TIPS \
    VF_GATE_NO_COLOR=1 VF_GATE_CACHE="$TMP/cache" VF_GATE_MANIFEST="$1" VF_GATE_ALLOW_SKIP="$2" \
    "$RUNNER" --stage push 2>&1)"
  RC=$?
}
has() { grep -qF -- "$1" <<<"$OUT"; }

echo "selftest-summary: runner $RUNNER"

echo "case 1: zero skips"
run "$TMP/clean.yaml" 0
check "exit 0" "$([ "$RC" -eq 0 ]; echo $?)"
has "every declared check for stage 'push' ran and passed."; check "claims every check ran and passed" $?
has "ACCEPTED GAPS"; check "does not mention accepted gaps" $((! $? ))

echo "case 2: skips accepted with VF_GATE_ALLOW_SKIP=1"
run "$TMP/gappy.yaml" 1
check "exit 0 (accepting a skip is still a pass)" "$([ "$RC" -eq 0 ]; echo $?)"
has "GATE PASSED WITH ACCEPTED GAPS — 2 check(s) skipped: needs-missing-a, needs-missing-b"; check "names the gap: count and ids" $?
has "every declared check"; check "does not claim every declared check ran" $((! $? ))
has "ok-one"; check "the check that ran is not listed as skipped" "$(grep -F 'skipped:' <<<"$OUT" | grep -qF ok-one; echo $((! $? )))"

echo "case 3: skips not accepted"
run "$TMP/gappy.yaml" 0
check "exit 2" "$([ "$RC" -eq 2 ]; echo $?)"
has "GATE INCOMPLETE"; check "reports GATE INCOMPLETE" $?

if [ "$fails" -ne 0 ]; then
  printf '\nselftest-summary: %s assertion(s) FAILED\n' "$fails"
  printf -- '--- last output ---\n%s\n' "$OUT"
  exit 1
fi
echo "selftest-summary: all assertions held"
