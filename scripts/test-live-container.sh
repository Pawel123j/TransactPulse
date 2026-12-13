#!/usr/bin/env bash
# Uses only the disposable GitHub-hosted job's Compose resources. Local users can
# run tests/test_live_pipeline.py against their own explicitly isolated services.
set -euo pipefail
if [[ "${GITHUB_ACTIONS:-}" != true ]]; then
  echo 'This harness requires a disposable GitHub Actions runner.' >&2
  exit 1
fi
export LAKEHOUSE_BUCKET="tp-stage3-$(python -c 'import uuid; print(uuid.uuid4().hex)')"
export MINIO_ROOT_USER=transactpulse-ci-fixture
export MINIO_ROOT_PASSWORD PIPELINE_S3_SECRET DASHBOARD_S3_SECRET
PIPELINE_S3_SECRET=$(openssl rand -hex 32)
DASHBOARD_S3_SECRET=$(openssl rand -hex 32)
echo "::add-mask::$PIPELINE_S3_SECRET"
echo "::add-mask::$DASHBOARD_S3_SECRET"
MINIO_ROOT_PASSWORD=$(python -c 'import secrets; print(secrets.token_hex(24))')
echo "::add-mask::$MINIO_ROOT_PASSWORD"
compose=(docker compose -f infra/docker-compose.yml)
cleanup() {
  status=$?
  if [[ $status != 0 ]]; then "${compose[@]}" ps -a; fi
  "${compose[@]}" down --volumes
  docker volume rm -f tp-live-ivy >/dev/null
  exit "$status"
}
trap cleanup EXIT
"${compose[@]}" up -d --no-build --wait --wait-timeout 180 kafka minio
"${compose[@]}" run --rm --no-deps createbuckets
# Provision twice to exercise existing-user and existing-bucket paths.
"${compose[@]}" run --rm --no-deps createbuckets
docker run --rm --network transactpulse --entrypoint python3 \
  -e PIPELINE_S3_SECRET -e DASHBOARD_S3_SECRET -e LAKEHOUSE_BUCKET \
  --mount "type=bind,src=$PWD/tests,dst=/checks,readonly" \
  transactpulse/streaming:latest /checks/storage_permissions.py
# Extract connector coordinates from the actual runtime image, avoiding a second
# copy of the Spark/Delta/Hadoop version list in this test harness.
submit_args=$(docker image inspect transactpulse/streaming:latest \
  --format '{{json .Config.Entrypoint}}' | python -c \
  'import json,sys; print(" ".join(json.load(sys.stdin)[1:-1]) + " pyspark-shell")')
# Resolve the jars into a fresh Ivy volume first, with retries like
# infra/integration-test.sh, so a transient Maven Central refusal (Ivy reports it
# as "module not found") does not fail the replay test before it starts.
for attempt in 1 2 3 4 5; do
  docker run --rm -v tp-live-ivy:/tmp/.ivy2 -e "PYSPARK_SUBMIT_ARGS=$submit_args" \
    --entrypoint python3 transactpulse/streaming:latest -c \
    'from pyspark.sql import SparkSession as S; S.builder.getOrCreate().stop()' \
    >/tmp/tp-live-ivy.log 2>&1 && { echo "Spark packages cached (attempt $attempt)"; break; }
  if [[ $attempt == 5 ]]; then tail -40 /tmp/tp-live-ivy.log; exit 1; fi
  echo "Spark package resolution failed (attempt $attempt), retrying in 30s"; sleep 30
done
docker run --rm --network transactpulse -v tp-live-ivy:/tmp/.ivy2 \
  --mount "type=bind,src=$PWD,dst=/app,readonly" \
  -e DASHBOARD_S3_SECRET -e TP_LIVE_INTEGRATION=1 -e TP_REQUIRE_SPARK=1 \
  -e "TP_TEST_BUCKET=$LAKEHOUSE_BUCKET" -e KAFKA_BOOTSTRAP_SERVERS=kafka:9092 \
  -e S3_ENDPOINT=http://minio:9000 -e "S3_ACCESS_KEY=tp-pipeline" \
  -e "S3_SECRET_KEY=$PIPELINE_S3_SECRET" \
  -e "PYSPARK_SUBMIT_ARGS=$submit_args" \
  --entrypoint bash transactpulse/streaming:latest -c '
    set -euo pipefail
    python3 -m venv --system-site-packages /tmp/live-test-env
    /tmp/live-test-env/bin/pip install --no-cache-dir -r dashboard/requirements.txt "pytest>=9.1.1,<10"
    export PYSPARK_PYTHON=/tmp/live-test-env/bin/python
    /tmp/live-test-env/bin/python -m pytest -q -p no:cacheprovider tests/test_live_pipeline.py
  '
