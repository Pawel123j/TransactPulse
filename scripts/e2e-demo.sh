#!/usr/bin/env bash
# Reproducible end-to-end demo from a clean checkout (synthetic data only).
#
#   bash scripts/e2e-demo.sh
#
# Needs: Python 3.11, a JDK 17 or 21 on PATH/JAVA_HOME, internet access to PyPI and
# Maven Central (first run only). No Docker, Kafka, MinIO or Airflow.
# Creates .venv-e2e/ and .cache/delta-jars/ in the repository (both git-ignored),
# runs tests/test_e2e_demo.py and keeps the run's outputs in .cache/e2e-demo/.
set -euo pipefail
cd "$(dirname "$0")/.."

PYTHON_BIN="${PYTHON_BIN:-python3.11}"
VENV="${TP_E2E_VENV:-.venv-e2e}"
JAR_DIR=".cache/delta-jars"
OUT_DIR=".cache/e2e-demo"
DELTA_VERSION="4.4.1"

command -v "$PYTHON_BIN" >/dev/null || { echo "missing $PYTHON_BIN (set PYTHON_BIN)" >&2; exit 2; }
command -v java >/dev/null || { echo "missing java: install a JDK 17 or 21" >&2; exit 2; }

if [[ ! -x "$VENV/bin/python" ]]; then
  "$PYTHON_BIN" -m venv "$VENV"
fi
"$VENV/bin/python" -m pip install --quiet --upgrade pip
"$VENV/bin/python" -m pip install --quiet -r requirements-dev.txt -r requirements-spark.txt

# Delta jars, checksum-pinned (same digests as the CI spark-tests job), fetched with
# retries instead of letting Ivy resolve them inside the test JVM.
mkdir -p "$JAR_DIR"
fetch_delta() {
  local artifact="$1" digest="$2" file="$JAR_DIR/$1-$DELTA_VERSION.jar" host
  if [[ -f "$file" ]] && printf '%s  %s\n' "$digest" "$file" | sha256sum --check --strict --status -; then
    return 0
  fi
  for host in repo.maven.apache.org repo1.maven.org maven-central.storage-download.googleapis.com; do
    if curl --fail --silent --show-error --location --proto '=https' --proto-redir '=https' \
      --connect-timeout 15 --max-time 90 --retry 2 --retry-delay 5 --retry-all-errors \
      -o "$file.part" "https://$host/maven2/io/delta/$artifact/$DELTA_VERSION/$artifact-$DELTA_VERSION.jar"; then
      printf '%s  %s\n' "$digest" "$file.part" | sha256sum --check --strict -
      mv "$file.part" "$file"
      return 0
    fi
  done
  echo "could not download $artifact $DELTA_VERSION" >&2
  return 1
}
fetch_delta delta-spark_2.13 2b1d2cd411bf0bbced64b96fe621f8ffce7bb6e394c8064ab783fc6edce449be
fetch_delta delta-storage f585818d646cb3625b305270ec24f3e6f0b6ea63ed9bac1ae8f340f8faaeae8f

export TP_DELTA_TEST_JARS="$PWD/$JAR_DIR/delta-spark_2.13-$DELTA_VERSION.jar,$PWD/$JAR_DIR/delta-storage-$DELTA_VERSION.jar"
export TP_REQUIRE_SPARK=1 SPARK_LOCAL_IP=127.0.0.1 TZ=UTC

# The run's Delta tables, DQ/drift reports and summary.json stay in $OUT_DIR.
rm -rf "$OUT_DIR"
mkdir -p "$OUT_DIR"
export TP_E2E_OUTPUT_DIR="$PWD/$OUT_DIR"
"$VENV/bin/python" -m pytest -q -rs -p no:cacheprovider tests/test_e2e_demo.py
echo
echo "E2E demo PASSED. Summary: $OUT_DIR/summary.json"
echo "Lakehouse tables: $OUT_DIR/lakehouse  Reports: $OUT_DIR/reports"
