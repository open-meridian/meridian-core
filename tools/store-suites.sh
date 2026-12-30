#!/usr/bin/env bash
# The stores' Postgres suites, as test-store has always run them: one after
# another, on the one test database, under nextest's default test groups,
# every test. One definition for both places that run them (v31b item 7,
# stage 5b; decisions log 2026-12-08, "one definition"):
#
#   - `make test-store` (CI's stores stages): every suite, from the tests
#     image (docker-compose.yaml's `tests`), on compose's test database;
#   - the fast gate's `store` stage (make pre-push): the suites of the crates
#     a change reaches (tools/pre_push.py --suites), from the rust stage's own
#     build (Dockerfile.rust's `store`), on the same database, published on
#     the build's host network.
#
# Where the binaries come from is the one thing that differs, and it is an
# input: run-tests' directory (MERIDIAN_TESTS_DIR), the tests image's /tests,
# or one the store stage lists the build's binaries in, where they are.
#
#   store-suites.sh [--leg <m>/<n>] [<package>...]
#       Run the named packages' suites (every suite when none is named), in
#       this file's order, each by run-tests. The first that fails stops the
#       run with its status, as test-store's run-tests always did. Each says
#       how long it took, and the throughput floors' figures are printed,
#       passing or not.
#
#       With --leg, share m of n of each suite (CI's legs, side by side).
#       nextest deals a suite's tests out in turn once its filters have
#       chosen them, so shares 1 to n hold every test once, and no two differ
#       by more than one test a suite. A suite of fewer than n tests leaves a
#       share empty, which passes. A leg's JUnit files carry its number.
#
#   store-suites.sh list
#       Every suite's package, one a line: the crates with a `postgres` test
#       target, as check-test-targets holds them to be.
#
# Its own lines begin `store-suites:`, for the make targets to show from the
# whole of a run's output.

set -euo pipefail

# Each package's suite and the filter it runs with: a binary of modules
# (tests/postgres/main.rs) is selected by its modules' names, every one of
# them (tools/check_test_targets.py).
suite() {
  case "$1" in
    meridian-instrument) run-tests -p meridian-instrument --test postgres ;;
    meridian-street) run-tests -p meridian-street --test postgres ;;
    meridian-bor) run-tests -p meridian-bor --test postgres ;;
    meridian-lake) run-tests -p meridian-lake --test postgres ;;
    meridian-config) run-tests -p meridian-config --test postgres ;;
    meridian-dashboard-bin) run-tests -p meridian-dashboard-bin --test postgres ;;
    meridian-member) run-tests -p meridian-member --test postgres \
      -- grants:: waiting:: probe:: serving:: scratch:: database_rights:: floor:: no_floor:: control_timeline:: ;;
    meridian-conductor-bin) run-tests -p meridian-conductor-bin --test postgres -- preflight:: ;;
  esac
}
SUITES=(meridian-instrument meridian-street meridian-bor meridian-lake meridian-config meridian-dashboard-bin
        meridian-member meridian-conductor-bin)

if [ "${1:-}" = list ]; then
  printf '%s\n' "${SUITES[@]}"
  exit 0
fi

leg=
if [ "${1:-}" = --leg ]; then
  leg=${2:?store-suites: --leg takes <m>/<n>}
  shift 2
  export MERIDIAN_JUNIT_RUN=${leg%%/*}
  run-tests() { command run-tests --partition "slice:$leg" "$@"; }
fi

chosen=("$@")
[ ${#chosen[@]} -gt 0 ] || chosen=("${SUITES[@]}")
for package in "${chosen[@]}"; do
  case " ${SUITES[*]} " in
    *" $package "*) ;;
    *) echo "store-suites: $package has no Postgres suite here; they are: ${SUITES[*]}" >&2; exit 2 ;;
  esac
done

# The two throughput floors, each alone by its test group
# (.config/nextest.toml): their figures, from what the run printed.
floors() {
  grep -h -e 'SPEED lake' -e 'bench: [0-9]* versions/s' "$1" | sed 's/^/store-suites: floor: /' || true
}

out=$(mktemp)
began=$(date +%s)
for package in "${chosen[@]}"; do
  from=$(date +%s)
  set +e
  suite "$package" 2>&1 | tee -a "$out"
  status=${PIPESTATUS[0]}
  set -e
  if [ "$status" != 0 ]; then
    echo "store-suites: $package FAILED in $(( $(date +%s) - from ))s"
    floors "$out"
    rm -f "$out"
    exit "$status"
  fi
  echo "store-suites: $package OK in $(( $(date +%s) - from ))s"
done
floors "$out"
rm -f "$out"
echo "store-suites: ${leg:+leg $leg of }${#chosen[@]} suite(s) one after another in $(( $(date +%s) - began ))s: ${chosen[*]}"
