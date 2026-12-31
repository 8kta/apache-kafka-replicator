#!/usr/bin/env bash
# Runs the whole test suite (unit + end-to-end) against several Kafka versions: brokers, Connect worker and the
# Docker image all use apache/kafka:<version>. Results go to target/kafka-versions/<version>.log and a summary.
#
#   scripts/test-kafka-versions.sh                 # the default list
#   scripts/test-kafka-versions.sh 3.9.1 4.1.1     # chosen versions
set -uo pipefail

VERSIONS=("$@")
if [[ ${#VERSIONS[@]} -eq 0 ]]; then
    VERSIONS=(3.7.2 3.8.1 3.9.1 4.0.1 4.1.1 4.2.0)
fi

cd "$(dirname "$0")/.."
OUT=target/kafka-versions
mkdir -p "$OUT"
mvn -q -DskipTests package || exit 1

SUMMARY="$OUT/summary.txt"
: > "$SUMMARY"
for version in "${VERSIONS[@]}"; do
    echo "=== Kafka $version"
    log="$OUT/$version.log"
    start=$(date +%s)
    mvn verify -Dit.kafka.image="apache/kafka:$version" > "$log" 2>&1
    status=$?
    took=$(( $(date +%s) - start ))
    unit=$(grep -E "Tests run: [0-9]+, Failures: [0-9]+, Errors: [0-9]+, Skipped: [0-9]+$" "$log" | head -1 | sed 's/.*Tests run/Tests run/')
    e2e=$(grep -E "Tests run: [0-9]+, Failures: [0-9]+, Errors: [0-9]+, Skipped: [0-9]+$" "$log" | tail -1 | sed 's/.*Tests run/Tests run/')
    result=$([[ $status -eq 0 ]] && echo PASS || echo FAIL)
    printf '%-8s %s  unit: %s | end-to-end: %s  (%d min)\n' "$version" "$result" "$unit" "$e2e" $((took / 60)) | tee -a "$SUMMARY"
    grep -E "^\[ERROR\]   " "$log" | head -10 | tee -a "$SUMMARY"
done
echo
cat "$SUMMARY"
