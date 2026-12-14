"""Reproducible end-to-end demo run on synthetic data (no Docker, Kafka broker or S3).

Drives the real project components in pipeline order against local Delta tables:

    generator -> JSON wire format (Kafka record shape) -> bronze (Delta)
    -> silver (cast, FX, DQ rules, quarantine, dedup, MERGE) -> quality report + gate
    -> gold (aggregates, rule signals, ML scoring UDF, drift report)
    -> serving (DuckDB over the gold Delta snapshots, dashboard SQL)

The input is fully synthetic and deterministic: a seeded ``TransactionGenerator``
batch plus five hand-written scenario records whose outcome is known in advance
(clear legit, clear high risk, a Kafka redelivery of the high-risk record, and two
malformed records). The run writes ``summary.json``; ``tests/test_e2e_demo.py``
compares it with ``tests/fixtures/e2e_demo_expected.json``.

Usage::

    python -m tests.e2e_demo_pipeline OUTPUT_DIR [--write-expected]

Spark needs the Delta jars at JVM start: they come from ``TP_DELTA_TEST_JARS``
(comma-separated local jars, as in CI) or are resolved by ``delta-spark`` via Ivy.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

#: Fixed inputs: changing any of them changes the expected results.
GENERATOR_SEED = 20261214
GENERATOR_COUNT = 400
GENERATOR_FRAUD_RATE = 0.05  # higher than the stream default, so labels exist in 400 rows
GENERATOR_NOW = datetime(2026, 11, 15, 12, 0, tzinfo=UTC)
TOPIC = "transactions.raw"

EXPECTED_PATH = Path(__file__).resolve().parent / "fixtures" / "e2e_demo_expected.json"

_SCENARIO_BASE = {
    "account_id": "ACC-DEMO-0001",
    "device_id": "DEV-DEMO-0001",
}

#: Hand-written scenario records with a known expected outcome.
SCENARIOS: dict[str, dict[str, Any]] = {
    "legit_local_grocery": {
        **_SCENARIO_BASE,
        "transaction_id": "demo-legit-0001",
        "timestamp": "2026-11-15T12:30:00+00:00",
        "amount": 45.9,
        "currency": "PLN",
        "merchant_category": "grocery",
        "country": "PL",
        "channel": "POS",
        "is_fraud_label": False,
    },
    "high_risk_foreign_gambling": {
        **_SCENARIO_BASE,
        "transaction_id": "demo-risk-0001",
        "timestamp": "2026-11-15T02:15:00+00:00",
        "amount": 2500.0,
        "currency": "USD",
        "merchant_category": "gambling",
        "country": "US",
        "channel": "ONLINE",
        "device_id": "DEV-DEMO-UNKNOWN",
        "is_fraud_label": True,
    },
    "negative_amount": {
        **_SCENARIO_BASE,
        "transaction_id": "demo-bad-amount",
        "timestamp": "2026-11-15T13:00:00+00:00",
        "amount": -10.0,
        "currency": "PLN",
        "merchant_category": "fuel",
        "country": "PL",
        "channel": "POS",
        "is_fraud_label": False,
    },
    "unknown_currency": {
        **_SCENARIO_BASE,
        "transaction_id": "demo-bad-currency",
        "timestamp": "2026-11-15T13:05:00+00:00",
        "amount": 99.0,
        "currency": "XXX",
        "merchant_category": "fashion",
        "country": "DE",
        "channel": "ONLINE",
        "is_fraud_label": False,
    },
}

#: Kafka redelivery: the high-risk record arrives a second time at a later offset.
REDELIVERED_SCENARIO = "high_risk_foreign_gambling"


def build_input_records() -> list[dict[str, Any]]:
    """Return the ordered list of JSON payloads that play the role of the Kafka topic."""
    from ingestion.config import GeneratorConfig
    from ingestion.generator import TransactionGenerator
    from ingestion.schema import validate

    generator = TransactionGenerator(
        GeneratorConfig(
            seed=GENERATOR_SEED,
            fraud_rate=GENERATOR_FRAUD_RATE,
            num_accounts=300,
            num_devices=500,
        )
    )
    records = []
    for tx in generator.stream(GENERATOR_COUNT, now=GENERATOR_NOW):
        record = tx.to_dict()
        if validate(record):  # generator output must always be schema-valid
            raise AssertionError(f"generator produced an invalid record: {record}")
        records.append(record)
    records.extend(SCENARIOS.values())
    records.append(SCENARIOS[REDELIVERED_SCENARIO])
    return records


@dataclass
class LocalPaths:
    """Local Delta locations standing in for ``s3a://lakehouse/...``."""

    root: Path

    def __post_init__(self) -> None:
        self.root = Path(self.root)

    @property
    def model_path(self) -> str:
        # Deliberately absent: the demo pins the deterministic heuristic model,
        # whatever a developer may have trained into models/ locally.
        return str(self.root / "no-trained-model" / "fraud_model.pkl")


def _local_configs(root: Path):
    from lakehouse.config import GoldConfig, SilverConfig

    @dataclass
    class DemoSilver(SilverConfig):
        directory: str = ""

        @property
        def bronze_path(self) -> str:
            return f"{self.directory}/bronze/transactions"

        @property
        def silver_path(self) -> str:
            return f"{self.directory}/silver/transactions"

        @property
        def quarantine_path(self) -> str:
            return f"{self.directory}/silver/quarantine"

    @dataclass
    class DemoGold(GoldConfig):
        directory: str = ""

        @property
        def silver_path(self) -> str:
            return f"{self.directory}/silver/transactions"

        def gold_path(self, table: str) -> str:
            return f"{self.directory}/gold/{table}"

    silver = DemoSilver(
        directory=str(root / "lakehouse"),
        optimize_zorder=False,
        docs_dir=str(root / "reports" / "data_quality"),
    )
    gold = DemoGold(
        directory=str(root / "lakehouse"),
        model_path=LocalPaths(root).model_path,
        docs_dir=str(root / "reports" / "drift"),
    )
    return silver, gold


def start_spark():
    """Local Spark session with Delta, pinned to UTC and one partition."""
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[1]")
        .appName("transactpulse-e2e-demo")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.default.parallelism", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.databricks.delta.snapshotPartitions", "1")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
    )
    jars = os.environ.get("TP_DELTA_TEST_JARS")
    if jars:
        builder = builder.config("spark.jars", jars)
    else:
        from delta import configure_spark_with_delta_pip

        builder = configure_spark_with_delta_pip(builder)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def _spark_round2(value: float) -> float:
    """Mirror Spark's ``round(x, 2)`` on doubles: HALF_UP on the shortest decimal repr.

    Python's ``round`` works on the exact binary value (88.35 * 4.3 -> 379.9), Spark
    on ``Double.toString`` (-> 379.91), so the reference must use the Spark rule.
    """
    from decimal import ROUND_HALF_UP, Decimal

    return float(Decimal(repr(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def _serve_gold(gold, tables: tuple[str, ...]) -> dict[str, Any]:
    """Query gold the way the dashboard does: DuckDB over Delta snapshots."""
    import duckdb
    from deltalake import DeltaTable

    from dashboard.data_access import KPI_SQL, TOP_SCORED_SQL

    con = duckdb.connect()
    try:
        for name in tables:
            con.register(name, DeltaTable(gold.gold_path(name)).to_pyarrow_dataset())
        total_tx, total_volume, total_fraud, countries = con.execute(KPI_SQL).fetchone()
        top = con.execute(TOP_SCORED_SQL).fetchdf()
    finally:
        con.close()
    return {
        "kpi_total_tx": int(total_tx),
        "kpi_total_volume_pln": round(float(total_volume), 2),
        "kpi_total_fraud_labels": int(total_fraud),
        "kpi_countries": int(countries),
        "top_scored_first_id": str(top.iloc[0]["transaction_id"]) if len(top) else None,
        "top_scored_rows": len(top),
    }


def run(root: Path) -> dict[str, Any]:  # noqa: PLR0915 -- one linear pipeline, kept readable
    """Run the whole demo under ``root`` and return the summary dict."""
    from pyspark.sql import functions as F

    from ingestion.serializers import JsonSerializer
    from lakehouse.fx_rates import FX_RATES_TO_PLN, fx_rates_dataframe
    from lakehouse.gold_job import run_step
    from lakehouse.ml.features import build_features
    from lakehouse.ml.model import HeuristicFraudModel
    from lakehouse.quality import generate_report
    from lakehouse.quality_gate import run_gate
    from lakehouse.retraining import decide_retraining
    from lakehouse.silver_job import read_bronze, upsert_silver, write_quarantine
    from lakehouse.transforms import to_silver
    from streaming.schema import TRANSACTION_PAYLOAD_SCHEMA
    from streaming.transforms import build_bronze_frame

    root = Path(root)
    silver_cfg, gold_cfg = _local_configs(root)
    records = build_input_records()
    serializer = JsonSerializer()

    spark = start_spark()
    try:
        # 1. "Kafka" records: the producer's exact wire bytes in the Kafka source schema.
        kafka_rows = [
            (
                str(record.get("account_id", "")).encode(),
                serializer.serialize(record),
                TOPIC,
                0,
                offset,
                GENERATOR_NOW,
            )
            for offset, record in enumerate(records)
        ]
        raw = spark.createDataFrame(
            kafka_rows,
            "key binary, value binary, topic string, partition int, "
            "offset long, timestamp timestamp",
        )

        # 2. Bronze: the streaming job's own shaping function, persisted as Delta.
        bronze = build_bronze_frame(raw, TRANSACTION_PAYLOAD_SCHEMA)
        bronze.write.format("delta").partitionBy("ingestion_date").save(silver_cfg.bronze_path)

        # 3. Silver: same functions as lakehouse.silver_job.main, run twice to prove
        #    the MERGE is idempotent (a re-run must not duplicate rows).
        for _ in range(2):
            valid, rejected = to_silver(read_bronze(spark, silver_cfg), fx_rates_dataframe(spark))
            upsert_silver(spark, valid, silver_cfg)
        write_quarantine(rejected, silver_cfg)
        silver = spark.read.format("delta").load(silver_cfg.silver_path)
        quarantine = spark.read.format("delta").load(silver_cfg.quarantine_path)
        quarantine_rows = quarantine.select("transaction_id", "dq_errors").collect()

        # 4. Data-quality report + the blocking gate the Airflow DAG runs.
        quality = generate_report(
            silver, quarantine_count=len(quarantine_rows), docs_dir=silver_cfg.docs_dir
        )
        gate_exit = run_gate(Path(silver_cfg.docs_dir) / "silver_quality_report.json")

        # 5. Gold: aggregates, rule signals, Spark pandas_udf scoring, drift.
        run_step("all", gold_cfg, spark)
        scored = spark.read.format("delta").load(gold_cfg.gold_path("scored_transactions"))
        signals = spark.read.format("delta").load(gold_cfg.gold_path("fraud_signals"))
        daily = spark.read.format("delta").load(gold_cfg.gold_path("daily_volume_by_country"))

        scored_rows = scored.select(
            "transaction_id",
            "event_time",
            "amount_pln",
            "channel",
            "merchant_category",
            "country",
            "is_fraud_label",
            "fraud_score",
            "fraud_flag",
        ).collect()
        signal_counts = {r.transaction_id: r.signal_count for r in signals.collect()}
        daily_totals = daily.agg(
            F.sum("tx_count").alias("tx"), F.round(F.sum("total_volume_pln"), 2).alias("vol")
        ).first()
        silver_volume = silver.agg(F.round(F.sum("amount_pln"), 2).alias("vol")).first().vol
        bronze_count = spark.read.format("delta").load(silver_cfg.bronze_path).count()
        silver_count = silver.count()
        silver_distinct_ids = silver.select("transaction_id").distinct().count()
    finally:
        spark.stop()

    # 6. Cross-check: every Spark UDF score equals the pure-Python reference scorer
    #    applied to the ORIGINAL input record (independent of bronze/silver code).
    reference_model = HeuristicFraudModel()
    inputs_by_id = {record["transaction_id"]: record for record in records}
    max_score_gap = 0.0
    for row in scored_rows:
        source = inputs_by_id[row.transaction_id]
        expected = reference_model.score_one(
            build_features(
                {
                    "amount_pln": _spark_round2(
                        source["amount"] * FX_RATES_TO_PLN[source["currency"]]
                    ),
                    "event_time": source["timestamp"],
                    "channel": source["channel"],
                    "merchant_category": source["merchant_category"],
                    "country": source["country"],
                }
            )
        )
        max_score_gap = max(max_score_gap, abs(row.fraud_score - expected))

    by_id = {row.transaction_id: row for row in scored_rows}
    labelled_fraud = [r for r in scored_rows if r.is_fraud_label]
    labelled_legit = [r for r in scored_rows if not r.is_fraud_label]
    flagged = [r for r in scored_rows if r.fraud_flag]
    true_positives = [r for r in flagged if r.is_fraud_label]
    drift = json.loads((Path(gold_cfg.docs_dir) / "drift_report.json").read_text())
    retrain = decide_retraining(drift)
    serving = _serve_gold(gold_cfg, ("daily_volume_by_country", "scored_transactions"))

    def mean(values: list[float]) -> float:
        return round(sum(values) / len(values), 4) if values else 0.0

    scenarios = {}
    for name, record in SCENARIOS.items():
        row = by_id.get(record["transaction_id"])
        scenarios[name] = (
            {
                "layer": "gold",
                "amount_pln": row.amount_pln,
                "fraud_score": round(row.fraud_score, 4),
                "fraud_flag": bool(row.fraud_flag),
                "signal_count": signal_counts[record["transaction_id"]],
            }
            if row is not None
            else {
                "layer": "quarantine",
                "dq_errors": sorted(
                    e
                    for q in quarantine_rows
                    if q.transaction_id == record["transaction_id"]
                    for e in q.dq_errors
                ),
            }
        )

    return {
        "input": {
            "generator_seed": GENERATOR_SEED,
            "generator_records": GENERATOR_COUNT,
            "scenario_records": len(SCENARIOS),
            "redelivered_records": 1,
            "kafka_records": len(records),
        },
        "bronze": {"rows": bronze_count},
        "silver": {
            "rows": silver_count,
            "distinct_transaction_ids": silver_distinct_ids,
            "quarantine_rows": len(quarantine_rows),
            "quality_row_count": quality["row_count"],
            "quality_duplicate_ids": quality["duplicate_ids"],
            "quality_gate_exit_code": gate_exit,
        },
        "gold": {
            "scored_rows": len(scored_rows),
            "daily_tx_count": int(daily_totals.tx),
            "daily_volume_pln": float(daily_totals.vol),
            "silver_volume_pln": float(silver_volume),
            "model_kind": drift["model_kind"],
            "udf_matches_reference_scorer": max_score_gap < 1e-9,
            "flag_threshold": 0.5,
            "flagged": len(flagged),
            "labelled_fraud": len(labelled_fraud),
            "true_positives": len(true_positives),
            "mean_score_labelled_fraud": mean([r.fraud_score for r in labelled_fraud]),
            "mean_score_labelled_legit": mean([r.fraud_score for r in labelled_legit]),
            "drift_fraud_score_reference_n": drift["metrics"]["fraud_score"]["reference_n"],
            "drift_fraud_score_live_n": drift["metrics"]["fraud_score"]["live_n"],
            "drift_not_comparable": sorted(retrain.not_comparable),
            "retrain_triggered": retrain.should_retrain,
        },
        "serving": serving,
        "scenarios": scenarios,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("output_dir", type=Path)
    parser.add_argument(
        "--write-expected",
        action="store_true",
        help=f"Overwrite {EXPECTED_PATH.name} with this run (review the diff before committing).",
    )
    args = parser.parse_args(argv)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    summary = run(args.output_dir)
    text = json.dumps(summary, indent=2, sort_keys=True) + "\n"
    (args.output_dir / "summary.json").write_text(text, encoding="utf-8")
    if args.write_expected:
        EXPECTED_PATH.parent.mkdir(parents=True, exist_ok=True)
        EXPECTED_PATH.write_text(text, encoding="utf-8")
    print(text)  # noqa: T201
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
