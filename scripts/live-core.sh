#!/usr/bin/env bash
# Live proof through the platform: starts this connector, the core and its OKF
# sink as three containers under TLS with a token for each caller (the core's
# compose stack), and runs liveCoreTest, which makes two Extract passes over
# the test space and compares the bundle with what the site returns, read-only
# against the site. With --limits it runs liveCoreLimitsTest instead, on a
# stack with a second sink and a ledger that works through 7 rows at a time
# (LEDGER_BATCH_SIZE): that test freezes the sink, gives the containers small
# message limits, and writes a page over 4 MiB to the test space, which it
# removes again. With --watch it runs liveCoreWatchTest, with a connector that
# sends 5 requests a second (CONNECTOR_REQUESTS_PER_SECOND) and a core that
# keeps runs for 180 seconds (RUN_RETENTION_SECONDS): that test starts a watch
# run, kills the connector in the first pass, holds back the archives of a
# bundle, kills the core once old frames of the run are gone, and writes two
# small pages, which it removes again. With --sweep it runs liveCoreSweepTest, on a stack with a second sink that it freezes: that
# test kills the core and then the connector inside the space of a full pass
# and lets the next pass go on, read-only against the site. With --scale it
# runs liveCoreScaleTest, which seeds the test space with SCALE_PAGES pages
# (default 2000) and their attachments, left on the site, and times a full
# pass, a pass from the cursors, a pass after edits and passes after changes
# of access, which it takes back; a last full pass shows that they missed
# nothing. Prints the report of the test; the containers, their volumes and
# the bundle are removed at the end.
# Requires Docker with compose, the live credentials (CONFLUENCE_EMAIL,
# CONFLUENCE_API_TOKEN) and the images named by CORE_IMAGE, SINKS_IMAGE and
# CONNECTOR_IMAGE; CORE_PORT (9098) is the port of the core on this machine.
# Usage: scripts/live-core.sh [--limits | --watch | --sweep | --scale] [INTEGRATION_DIR]
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
task=liveCoreTest
test_class=ConfluenceLiveThroughCoreIT
report=grpc-confluence-service/build/live-core.md
if [[ "${1:-}" == --limits ]]; then
  shift
  task=liveCoreLimitsTest
  test_class=ConfluenceLiveCoreLimitsIT
  report=grpc-confluence-service/build/live-core-limits.md
  export COMPOSE_PROFILES=stuck-sink
  export LEDGER_BATCH_SIZE=${LEDGER_BATCH_SIZE:-7}
elif [[ "${1:-}" == --watch ]]; then
  shift
  task=liveCoreWatchTest
  test_class=ConfluenceLiveCoreWatchIT
  report=grpc-confluence-service/build/live-core-watch.md
  export CONNECTOR_REQUESTS_PER_SECOND=${CONNECTOR_REQUESTS_PER_SECOND:-5}
  # Shorter than the run the test watches.
  export RUN_RETENTION_SECONDS=${RUN_RETENTION_SECONDS:-180}
elif [[ "${1:-}" == --sweep ]]; then
  shift
  task=liveCoreSweepTest
  test_class=ConfluenceLiveCoreSweepIT
  report=grpc-confluence-service/build/live-core-sweep.md
  export COMPOSE_PROFILES=stuck-sink
elif [[ "${1:-}" == --scale ]]; then
  shift
  task=liveCoreScaleTest
  test_class=ConfluenceLiveCoreScaleIT
  report=grpc-confluence-service/build/live-core-scale.md
fi
[[ $# -le 1 ]] || { echo 'Usage: scripts/live-core.sh [--limits | --watch | --sweep | --scale] [INTEGRATION_DIR]' >&2; exit 2; }
integration=$(cd "${1:-../grpc-integration}" && pwd)
export CORE_IMAGE=${CORE_IMAGE:?CORE_IMAGE is not set}
export SINKS_IMAGE=${SINKS_IMAGE:?SINKS_IMAGE is not set}
export CONNECTOR_IMAGE=${CONNECTOR_IMAGE:?CONNECTOR_IMAGE is not set}
export CORE_PORT=${CORE_PORT:-9098}
: "${CONFLUENCE_EMAIL:?CONFLUENCE_EMAIL is not set}" "${CONFLUENCE_API_TOKEN:?CONFLUENCE_API_TOKEN is not set}"

work=$(mktemp -d)
stack="$work/stack"
# The stack every docker compose call is about, those of the test included.
export COMPOSE_PROJECT_NAME="live-core-$$"
export COMPOSE_ENV_FILES="$stack/stack.env"
export COMPOSE_FILE="$integration/compose/compose.yml:$PWD/scripts/live-core.yml"
# The log of a public run names no person: email addresses and account ids are cut out.
scrub() {
  sed -E -e 's/[^[:space:]"<>]+@[^[:space:]"<>]+/(email)/g' \
         -e 's/([0-9]+:)?[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}/(id)/g' -e 's/\b[0-9a-f]{24}\b/(id)/g'
}
gradle() {
  ./gradlew --no-daemon -PintegrationDir="$integration" "$@" > "$work/gradle.log" 2>&1
}
cleanup() {
  result=$?
  trap - EXIT
  if [[ -f "$stack/stack.env" ]]; then
    # A failed test can leave the second sink frozen; it cannot stop then.
    docker compose unpause > /dev/null 2>&1 || true
    if (( result != 0 )); then
      docker compose ps --all --format '{{.Service}} {{.State}} {{.ExitCode}}' || true
      docker compose logs --no-color --tail 60 2>&1 | cut -c1-400 | scrub || true
    fi
    docker compose down --volumes --timeout 10 > /dev/null 2>&1 || { echo 'The stack was not removed' >&2; result=1; }
  fi
  # The keys and the bundle belong to the user the images run as.
  if (( EUID == 0 )); then rm -rf "$work"; else sudo rm -rf "$work"; fi
  exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if ! gradle :grpc-confluence-output:okfPlugin; then
  tail -n 40 "$work/gradle.log"
  exit 1
fi
export OKF_RULES_DIR="$PWD/grpc-confluence-output/build/okf"
"$integration/compose/new-stack.sh" "$stack" > /dev/null
docker compose up --detach --wait --wait-timeout 120

rm -f "$report"
status=0
STACK_DIR="$stack" OPERATOR_TOKEN=$(sed -n 's/^OPERATOR_TOKEN=//p' "$stack/stack.env") \
  gradle ":grpc-confluence-service:$task" || status=$?
if [[ -s "$report" ]]; then
  scrub < "$report"
else
  echo 'No report was written: the proof did not run' >&2
  status=1
fi
if (( status != 0 )); then
  grep -E "^(BUILD|FAILURE)|error:|$test_class|(Error|Exception)(:|$)" "$work/gradle.log" \
    | cut -c1-300 | head -n 40 | scrub || true
fi
exit "$status"
