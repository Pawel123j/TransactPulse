"""End-to-end demo test: synthetic data through every main component to a fraud score.

Runs ``tests/e2e_demo_pipeline.py`` in a fresh interpreter (Delta jars must be on
the classpath when the JVM starts) and compares its summary with the committed
expected results in ``tests/fixtures/e2e_demo_expected.json``. No Docker, Kafka
broker, MinIO or Airflow: the Kafka hop uses the producer's real JSON bytes in the
Kafka source schema, and storage is local Delta. The full live stack is covered by
the ``e2e`` workflow (``infra/integration-test.sh``).

From a clean checkout: ``bash scripts/e2e-demo.sh`` (see README, "Reproducible
end-to-end demo").
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

from tests.spark_support import requires_spark

requires_spark()

REPO_ROOT = Path(__file__).resolve().parents[1]
EXPECTED = json.loads((REPO_ROOT / "tests/fixtures/e2e_demo_expected.json").read_text())


def _run_demo(output_dir: Path) -> dict:
    result = subprocess.run(
        [sys.executable, "-m", "tests.e2e_demo_pipeline", str(output_dir)],
        cwd=REPO_ROOT,
        env={**os.environ, "PYTHONPATH": str(REPO_ROOT), "TZ": "UTC"},
        capture_output=True,
        text=True,
        timeout=900,
        check=False,
    )
    assert result.returncode == 0, result.stdout[-4000:] + result.stderr[-8000:]
    return json.loads((output_dir / "summary.json").read_text())


def test_synthetic_demo_end_to_end(tmp_path: Path) -> None:
    # scripts/e2e-demo.sh sets TP_E2E_OUTPUT_DIR (an empty directory) to keep the run.
    keep = os.environ.get("TP_E2E_OUTPUT_DIR")
    summary = _run_demo(Path(keep) if keep else tmp_path)

    # Readable invariants first, so a failure says what broke, not just "JSON differs".
    inputs, bronze, silver, gold = (summary[k] for k in ("input", "bronze", "silver", "gold"))
    serving, scenarios = summary["serving"], summary["scenarios"]

    # Bronze keeps every Kafka record as-is, including the redelivery and bad rows.
    assert bronze["rows"] == inputs["kafka_records"]
    # Silver: two malformed rows quarantined, the redelivered row deduplicated,
    # and the second silver run (MERGE) added nothing.
    assert silver["quarantine_rows"] == 2
    assert silver["rows"] == inputs["kafka_records"] - 2 - inputs["redelivered_records"]
    assert silver["distinct_transaction_ids"] == silver["rows"]
    assert silver["quality_duplicate_ids"] == 0
    assert silver["quality_gate_exit_code"] == 0
    # Gold: every silver row is scored, aggregates reconcile with silver.
    assert gold["scored_rows"] == silver["rows"] == gold["daily_tx_count"]
    assert gold["daily_volume_pln"] == gold["silver_volume_pln"]
    assert gold["model_kind"] == "heuristic"
    assert gold["udf_matches_reference_scorer"] is True
    # Serving: the dashboard SQL over DuckDB sees the same numbers and the flagged rows.
    assert serving["kpi_total_tx"] == silver["rows"]
    assert serving["kpi_total_volume_pln"] == gold["silver_volume_pln"]
    assert serving["top_scored_rows"] == min(gold["flagged"], 50)
    assert serving["top_scored_first_id"] == "demo-risk-0001"
    # Known scenario outcomes.
    assert scenarios["legit_local_grocery"]["fraud_flag"] is False
    assert scenarios["high_risk_foreign_gambling"]["fraud_flag"] is True
    assert scenarios["high_risk_foreign_gambling"]["signal_count"] == 5
    assert scenarios["negative_amount"]["dq_errors"] == ["amount_in_range"]
    assert scenarios["unknown_currency"]["dq_errors"] == ["currency_allowed"]
    # The heuristic has no training reference: drift is reported as not comparable
    # and must not trigger retraining.
    assert gold["drift_fraud_score_reference_n"] == 0
    assert gold["retrain_triggered"] is False

    # Then the exact, documented expected results (README "Expected results").
    assert summary == EXPECTED
