#!/usr/bin/env bash
# Live proof through the platform, read-only against the site: starts this
# connector, the core and its OKF sink as three containers under TLS with a
# token for each caller (the core's compose stack), and runs liveCoreTest,
# which makes two Extract passes over the test space and compares the bundle
# with what the site returns. Prints the report of the test; the containers,
# their volumes and the bundle are removed at the end.
# Requires Docker with compose, the live credentials (CONFLUENCE_EMAIL,
# CONFLUENCE_API_TOKEN) and the images named by CORE_IMAGE, SINKS_IMAGE and
# CONNECTOR_IMAGE; CORE_PORT (9098) is the port of the core on this machine.
# Usage: scripts/live-core.sh [INTEGRATION_DIR]
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
[[ $# -le 1 ]] || { echo 'Usage: scripts/live-core.sh [INTEGRATION_DIR]' >&2; exit 2; }
integration=$(cd "${1:-../grpc-integration}" && pwd)
export CORE_IMAGE=${CORE_IMAGE:?CORE_IMAGE is not set}
export SINKS_IMAGE=${SINKS_IMAGE:?SINKS_IMAGE is not set}
export CONNECTOR_IMAGE=${CONNECTOR_IMAGE:?CONNECTOR_IMAGE is not set}
export CORE_PORT=${CORE_PORT:-9098}
: "${CONFLUENCE_EMAIL:?CONFLUENCE_EMAIL is not set}" "${CONFLUENCE_API_TOKEN:?CONFLUENCE_API_TOKEN is not set}"

work=$(mktemp -d)
stack="$work/stack"
report=grpc-confluence-service/build/live-core.md
compose=(docker compose --project-name "live-core-$$" --env-file "$stack/stack.env"
         -f "$integration/compose/compose.yml")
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
    if (( result != 0 )); then
      "${compose[@]}" ps --all --format '{{.Service}} {{.State}} {{.ExitCode}}' || true
      "${compose[@]}" logs --no-color --tail 60 core sinks connector 2>&1 | cut -c1-400 | scrub || true
    fi
    "${compose[@]}" down --volumes --timeout 10 > /dev/null 2>&1 || { echo 'The stack was not removed' >&2; result=1; }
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
"${compose[@]}" up --detach --wait --wait-timeout 120

rm -f "$report"
status=0
STACK_DIR="$stack" OPERATOR_TOKEN=$(sed -n 's/^OPERATOR_TOKEN=//p' "$stack/stack.env") \
  gradle :grpc-confluence-service:liveCoreTest || status=$?
if [[ -s "$report" ]]; then
  scrub < "$report"
else
  echo 'No report was written: the proof did not run' >&2
  status=1
fi
if (( status != 0 )); then
  grep -E '^(BUILD|FAILURE)|error:|ConfluenceLiveThroughCoreIT|(Error|Exception)(:|$)' "$work/gradle.log" \
    | cut -c1-300 | head -n 40 | scrub || true
fi
exit "$status"
