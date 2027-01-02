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
#   - a check's skip_env    -> "PASSED WITH DELIBERATE SKIPS", names the skipped ids,
#                              never claims every check ran, exit 0
#   - --only                -> "PASSED WITH NAMED CHECKS ONLY", names the ids that ran,
#                              never claims every check ran, exit 0
#   - a failed advisory     -> "PASSED WITH ADVISORY WARNINGS", names the failed ids,
#     check (enforce: false)   never claims every check passed, exit 0
#   - several of these      -> each is named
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

cat > "$TMP/optional.yaml" <<'YAML'
meta:
  name: selftest-optional
checks:
  - id: ok-one
    stage: push
    run: |
      true
  - id: optional-a
    stage: push
    skip_env: VF_SELFTEST_SKIP_A
    run: |
      true
  - id: optional-b
    stage: push
    skip_env: VF_SELFTEST_SKIP_B
    run: |
      true
YAML

cat > "$TMP/advisory.yaml" <<'YAML'
meta:
  name: selftest-advisory
checks:
  - id: ok-one
    stage: push
    run: |
      true
  - id: shadow-fails
    stage: push
    enforce: false
    run: |
      false
  - id: shadow-passes
    stage: push
    enforce: false
    run: |
      true
YAML

{ cat "$TMP/gappy.yaml"
  sed -n '/- id: optional-a/,$p' "$TMP/optional.yaml"
  sed -n '/- id: shadow-fails/,$p' "$TMP/advisory.yaml"
} > "$TMP/mixed.yaml"

fails=0
check() { # description, condition-result(0=ok)
  if [ "$2" -eq 0 ]; then printf '  ok    %s\n' "$1"; else printf '  FAIL  %s\n' "$1"; fails=$((fails + 1)); fi
}

# run <manifest> <allow_skip> [NAME=VALUE ...] -> OUT, RC. ONLY holds the ids for --only, if any.
ONLY=""
run() {
  OUT="$(env -u VF_PUSH_UPDATES -u VF_PUSH_REMOTE -u VF_PUSH_URL -u VF_OUTGOING -u VF_OUTGOING_TIPS \
    -u VF_SELFTEST_SKIP_A -u VF_SELFTEST_SKIP_B \
    VF_GATE_NO_COLOR=1 VF_GATE_CACHE="$TMP/cache" VF_GATE_MANIFEST="$1" VF_GATE_ALLOW_SKIP="$2" "${@:3}" \
    "$RUNNER" --stage push ${ONLY:+"--only=$ONLY"} 2>&1)"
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

echo "case 4: skips requested with skip_env"
run "$TMP/optional.yaml" 0 VF_SELFTEST_SKIP_A=1 VF_SELFTEST_SKIP_B=1
check "exit 0 (a deliberate skip does not block)" "$([ "$RC" -eq 0 ]; echo $?)"
has "GATE PASSED WITH DELIBERATE SKIPS — 2 check(s) skipped on request: optional-a, optional-b"; check "names the skips: count and ids" $?
has "every declared check"; check "does not claim every declared check ran" $((! $? ))
run "$TMP/optional.yaml" 0 VF_SELFTEST_SKIP_B=1
has "GATE PASSED WITH DELIBERATE SKIPS — 1 check(s) skipped on request: optional-b"; check "names only the check that was skipped" $?
run "$TMP/optional.yaml" 0
has "every declared check for stage 'push' ran and passed."; check "claims every check ran when no skip was requested" $?

echo "case 5: checks named with --only"
ONLY=ok-two run "$TMP/clean.yaml" 0
check "exit 0" "$([ "$RC" -eq 0 ]; echo $?)"
has "GATE PASSED WITH NAMED CHECKS ONLY — 1 check(s) ran: ok-two"; check "names the checks that ran" $?
has "every declared check"; check "does not claim every declared check ran" $((! $? ))

echo "case 6: an advisory check that fails"
run "$TMP/advisory.yaml" 0
check "exit 0 (an advisory failure does not block)" "$([ "$RC" -eq 0 ]; echo $?)"
has "GATE PASSED WITH ADVISORY WARNINGS — 1 check(s) failed without blocking: shadow-fails"; check "names the check that failed" $?
has "every declared check"; check "does not claim every declared check passed" $((! $? ))

echo "case 7: every kind in one run"
ONLY=ok-one,needs-missing-a,optional-a,shadow-fails
run "$TMP/mixed.yaml" 1 VF_SELFTEST_SKIP_A=1
check "exit 0 once the gap is accepted" "$([ "$RC" -eq 0 ]; echo $?)"
has "GATE PASSED WITH NAMED CHECKS ONLY — 2 check(s) ran: ok-one, shadow-fails"; check "names the checks that ran" $?
has "GATE PASSED WITH ACCEPTED GAPS — 1 check(s) skipped: needs-missing-a"; check "names the accepted gap" $?
has "GATE PASSED WITH DELIBERATE SKIPS — 1 check(s) skipped on request: optional-a"; check "names the requested skip" $?
has "GATE PASSED WITH ADVISORY WARNINGS — 1 check(s) failed without blocking: shadow-fails"; check "names the advisory failure" $?
has "every declared check"; check "does not claim every declared check ran" $((! $? ))
run "$TMP/mixed.yaml" 0 VF_SELFTEST_SKIP_A=1
check "exit 2 while the gap is not accepted" "$([ "$RC" -eq 2 ]; echo $?)"

if [ "$fails" -ne 0 ]; then
  printf '\nselftest-summary: %s assertion(s) FAILED\n' "$fails"
  printf -- '--- last output ---\n%s\n' "$OUT"
  exit 1
fi
echo "selftest-summary: all assertions held"
