#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )
COMPOSE_DIR="$( dirname "${SCRIPT_DIR}" )"

ACCUMULO_SERVICE="${ACCUMULO_SERVICE:-accumulo-manager}"
ACCUMULO_USER="${ACCUMULO_USER:-root}"
ACCUMULO_PASSWORD="${ACCUMULO_PASSWORD:-secret}"
RESULTS=$(mktemp -d)
trap 'rm -rf "${RESULTS}"' EXIT

compose() {
    docker compose -f "${COMPOSE_DIR}/docker-compose.yml" \
        --profile "${COMPOSE_PROFILE:-datawave-stack}" "$@"
}

shell() {
    # Bound both the Docker client and the shell process inside the container.
    timeout 90s docker compose -f "${COMPOSE_DIR}/docker-compose.yml" \
        --profile "${COMPOSE_PROFILE:-datawave-stack}" exec -T "${ACCUMULO_SERVICE}" \
        timeout 80s accumulo shell \
        --config-file /stack/accumulo-client.properties \
        -u "${ACCUMULO_USER}" -p "${ACCUMULO_PASSWORD}" "$@"
}

for commands in "${COMPOSE_DIR}"/stack/aggregator-tests/*.commands; do
    case_name=$(basename "${commands}" .commands)
    echo "Testing ${case_name}"

    if ! shell -fv "/stack/aggregator-tests/${case_name}.commands" >"${RESULTS}/shell.log" 2>&1; then
        echo "FAIL: ${case_name}: Accumulo shell failed" >&2
        cat "${RESULTS}/shell.log" >&2
        exit 1
    fi

    for stage in before after; do
        # Expected rows live beside the scan command. Convert only the formatter's
        # tab separator to a space; keys, values, row order and row counts must match.
        sed -n "s/^# EXPECT ${stage^^}: //p" "${commands}" >"${RESULTS}/expected"
        if [[ ! -s "${RESULTS}/expected" ]]; then
            echo "FAIL: ${case_name}: missing expected ${stage} rows" >&2
            exit 1
        fi
        compose exec -T "${ACCUMULO_SERVICE}" cat "/tmp/aggregator-ci-${case_name}.${stage}" \
            | tr '\t' ' ' >"${RESULTS}/actual"
        if ! diff -u --label "${case_name}: expected ${stage}" --label "${case_name}: actual ${stage}" \
            "${RESULTS}/expected" "${RESULTS}/actual"; then
            echo "FAIL: ${case_name}: ${stage} scan differs; table kept for inspection" >&2
            exit 1
        fi
        echo "  ${stage}: $(wc -l <"${RESULTS}/actual") entries match"
    done

    if ! shell -e "deletetable -f aggregator_ci_shardIndex_${case_name}" >>"${RESULTS}/shell.log" 2>&1; then
        echo "FAIL: ${case_name}: could not delete the test table" >&2
        cat "${RESULTS}/shell.log" >&2
        exit 1
    fi
    compose exec -T "${ACCUMULO_SERVICE}" rm -f \
        "/tmp/aggregator-ci-${case_name}.before" "/tmp/aggregator-ci-${case_name}.after"
    echo "PASS: ${case_name}"
done

echo "PASS: all six aggregator configurations"
