#!/usr/bin/env bash
# Prepares the workspace for unit testing. Safe to run more than once.
set -euo pipefail

cd "$(dirname "$0")/.."
SRC_DIR="data-pipeline-exercise"

# 1. Extract the exercise from the zip, unless it's already extracted.
#    Uses Python's zipfile so it doesn't depend on `unzip` being installed.
if [ ! -d "$SRC_DIR" ]; then
  zip_file="$(ls -1 ./*.zip 2>/dev/null | head -n 1 || true)"
  if [ -n "$zip_file" ]; then
    echo "Extracting $zip_file"
    python3 -m zipfile -e "$zip_file" .
  else
    echo "No zip found at the project root; skipping extraction." >&2
  fi
fi

# 2. Python: the Dagster code location's dependencies, plus test tools.
if [ -f "$SRC_DIR/dagster/requirements.txt" ]; then
  python3 -m pip install --user --upgrade pip
  python3 -m pip install --user -r "$SRC_DIR/dagster/requirements.txt" pytest
fi

# 3. Java: pre-fetch Maven dependencies so the first test run is fast.
#    Not fatal: tests still run online if this fails.
if [ -f "$SRC_DIR/flink-job/pom.xml" ]; then
  mvn -q -f "$SRC_DIR/flink-job/pom.xml" dependency:go-offline \
    || echo "Maven pre-fetch failed; dependencies will download on first build." >&2
fi

echo
echo "Ready."
echo "  Python tests:  cd $SRC_DIR/dagster && pytest"
echo "  Java tests:    cd $SRC_DIR/flink-job && mvn test"
echo "  Full stack:    cd $SRC_DIR && docker compose up --build"
