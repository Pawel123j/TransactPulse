> Current setup and verification: [recovery checks and limits](docs/RECOVERY_VALIDATION.md). Generate private Airflow settings as described in [orchestration](orchestration/README.md), then set `TP_AIRFLOW_ENV` to the generated `airflow.env` path before Compose commands. Existing database volumes require their existing credentials; do not regenerate credentials for them.

# TransactPulse

> **Real-Time Big Data Lakehouse for financial transactions.**
> Synthetic transactions flow through Kafka, are processed by Spark Structured
> Streaming, land in a Delta Lake medallion architecture on MinIO, and are served
> to analysts via DuckDB and a Streamlit dashboard — with Airflow orchestrating
> the batch layers and a fraud-scoring ML model in the loop.

![status](https://img.shields.io/badge/status-portfolio%20demo-blue)
[![License: All rights reserved](https://img.shields.io/badge/license-All%20rights%20reserved-red.svg)](LICENSE)
![python](https://img.shields.io/badge/python-3.11-3776AB)
![docker](https://img.shields.io/badge/run-docker%20compose-2496ED)
[![CI](https://github.com/Pawel123j/TransactPulse/actions/workflows/ci.yml/badge.svg)](https://github.com/Pawel123j/TransactPulse/actions/workflows/ci.yml)

---

## Case study

[`docs/CASE_STUDY.md`](docs/CASE_STUDY.md) — the engineering decisions behind
this system, written to be discussed rather than skimmed: why Delta over plain
Parquet, why the data-quality gate blocks instead of warning, why the drift
policy treats a missing reference as a monitoring gap rather than a healthy
signal, and the bugs that survived a green test suite.

## Table of contents

- [What is this?](#what-is-this)
- [Key features](#key-features)
- [Screenshots](#screenshots)
- [Architecture](#architecture)
- [Data flow](#data-flow)
- [Tech stack](#tech-stack)
- [Medallion architecture](#medallion-architecture-bronze--silver--gold)
- [Fraud-detection model](#fraud-detection-model)
- [Repository layout](#repository-layout)
- [Quickstart](#quickstart)
- [Reproducible end-to-end demo](#reproducible-end-to-end-demo-no-docker)
- [End-to-end verification](#end-to-end-verification-requires-a-local-docker-daemon)
- [Tests & quality gates](#tests--quality-gates)
- [Production & security considerations](#production--security-considerations)
- [Roadmap](#roadmap)
- [Architecture Decision Records](#architecture-decision-records)
- [What this project demonstrates](#what-this-project-demonstrates)
- [License](#license)

---

## What is this?

**TransactPulse** is a portfolio-grade Big Data project that simulates an
end-to-end, real-time **lakehouse** for payment transactions. It is built to
demonstrate the full modern data-engineering toolchain working together on a
single machine via `docker compose`:

- a **synthetic transaction generator** producing realistic payment events
  (log-normal amounts, hourly seasonality, ~0.3 % fraud, late-arriving events);
- **streaming ingestion** from Kafka into a Delta Lake **bronze** layer;
- **data-quality gated** cleansing into a **silver** layer (dedup, currency
  normalization, ISO standardization, quarantine for bad records);
- **analytical aggregates** and **ML fraud scoring** in a **gold** layer;
- **orchestration** of the batch path with Airflow;
- **interactive analytics** through DuckDB and a Streamlit dashboard.

> ⚠️ **No production data.** Every record is synthetic — generated locally. There
> is zero real banking data anywhere in this project.

**The problem it models.** Payment processors see a continuous stream of
transactions in which a tiny fraction is fraudulent. The data arrives messy
(duplicates, late events, mixed currencies, malformed payloads), and analysts
need trustworthy aggregates fast. TransactPulse ingests that stream, cleans and
validates it, scores every transaction for fraud risk, and serves the result —
with data-quality and model-drift reporting along the way.

---

## Key features

| Capability | Where |
| ---------- | ----- |
| Streaming ingestion (Kafka → Spark Structured Streaming → Delta) | [`streaming/`](streaming/README.md) |
| Medallion architecture (bronze → silver → gold) | [`streaming/`](streaming/), [`lakehouse/`](lakehouse/) |
| Schema & data validation, deduplication, currency normalization | [`lakehouse/transforms.py`](lakehouse/transforms.py) |
| Data-quality gate + quarantine table for rejected records | [`lakehouse/dq_rules.py`](lakehouse/dq_rules.py), [`quality_gate.py`](lakehouse/quality_gate.py) |
| Fraud scoring as a vectorized Spark `pandas_udf` (+ heuristic fallback) | [`lakehouse/ml/`](lakehouse/ml/) |
| Model drift detection (PSI / KS) | [`lakehouse/drift.py`](lakehouse/drift.py) |
| Orchestration of the batch path | [`orchestration/dags/`](orchestration/dags/) |
| Interactive dashboard over the gold layer | [`dashboard/`](dashboard/README.md) |
| Automated tests (core and Spark suites) + CI + security scanning | [`tests/`](tests/), [`.github/workflows/ci.yml`](.github/workflows/ci.yml) |

---

## Screenshots

The dashboard screenshot below is from the running offline demo and uses the
fixed synthetic Gold sample. It is not output from the streaming pipeline or
fraud model. Screenshots from Airflow and MinIO remain pending a full Compose
run; capture instructions are in [`docs/screenshots/README.md`](docs/screenshots/README.md).

![TransactPulse offline synthetic dashboard demo](docs/screenshots/dashboard-synthetic-demo.png)

---

## Architecture

```mermaid
flowchart LR
    subgraph ING["Ingestion"]
        GEN["Synthetic Transaction Generator<br/>(Faker + custom logic)"]
    end

    subgraph STREAM["Streaming Platform"]
        KAFKA[("Kafka KRaft<br/>topic: transactions.raw")]
    end

    subgraph PROC["Stream Processing"]
        SPARK["Spark Structured Streaming"]
    end

    subgraph LAKE["Lakehouse — Delta Lake on MinIO (S3)"]
        BRONZE[["Bronze<br/>raw, as-is"]]
        SILVER[["Silver<br/>cleansed + DQ"]]
        GOLD[["Gold<br/>aggregates + fraud_score"]]
        QUAR[["Silver / quarantine"]]
    end

    subgraph ML["ML"]
        MODEL["Fraud model<br/>(scikit-learn)"]
    end

    subgraph QUERY["Query & Serving"]
        DUCK["DuckDB"]
        DASH["Streamlit dashboard"]
    end

    subgraph ORCH["Orchestration"]
        AIRFLOW["Airflow<br/>medallion_pipeline DAG"]
    end

    GEN -->|JSON / Avro| KAFKA
    KAFKA --> SPARK
    SPARK --> BRONZE
    BRONZE --> SILVER
    SILVER -.bad records.-> QUAR
    SILVER --> GOLD
    MODEL -.batch scoring UDF.-> GOLD
    GOLD --> DUCK
    DUCK --> DASH

    AIRFLOW -. triggers .-> SILVER
    AIRFLOW -. triggers .-> GOLD
    AIRFLOW -. triggers .-> MODEL
```

## Data flow

```mermaid
sequenceDiagram
    autonumber
    participant G as Generator
    participant K as Kafka
    participant S as Spark Streaming
    participant B as Delta Bronze
    participant V as Delta Silver
    participant D as Delta Gold
    participant Q as DuckDB
    participant U as Streamlit

    G->>K: produce transaction events (transactions.raw)
    K->>S: consume micro-batches
    S->>B: append raw + ingestion metadata (exactly-once)
    Note over B,V: Airflow-triggered batch
    B->>V: dedup, cast, normalize, data-quality gates
    V->>D: aggregates + ML fraud scoring
    D->>Q: query gold tables (Delta)
    Q->>U: KPIs, fraud signals, data-quality & drift panels
```

---

## Tech stack

| Layer             | Technology                              | Role                                                      |
| ----------------- | --------------------------------------- | --------------------------------------------------------- |
| Ingestion         | Python 3.11, Faker, confluent-kafka     | Synthetic transaction generation + producer                |
| Streaming bus     | **Apache Kafka** (KRaft, no ZooKeeper)  | Durable event backbone (`transactions.raw`)                |
| Stream processing | **PySpark Structured Streaming**        | Kafka → Delta bronze, exactly-once                         |
| Storage format    | **Delta Lake**                          | ACID tables, time travel, schema evolution                 |
| Object store      | **MinIO** (S3-compatible)               | Local lakehouse storage (`s3a://lakehouse`)                |
| Data quality      | Native Spark rules + **Great Expectations** | Blocking gate + quarantine; GE suite for the report (optional dependency) |
| ML                | **scikit-learn**                        | Batch fraud scoring as a Spark `pandas_udf`, PSI/KS drift  |
| Orchestration     | **Apache Airflow**                      | `medallion_pipeline` + `train_fraud_model` DAGs            |
| Query engine      | **DuckDB**                              | Analytical SQL over the gold Delta tables                  |
| Dashboard         | **Streamlit**                           | KPIs, fraud signals, DQ & drift                            |
| Runtime           | **Docker Compose**                      | One-command stack                                          |
| Quality gates     | **pytest**, **ruff**, bandit, gitleaks  | Tests, lint/format, SAST & secret scanning                 |
| CI/CD             | **GitHub Actions**                      | Lint, unit tests, Spark tests, security checks, image builds |

> Stack rationale lives in [ADR 0002](docs/adr/0002-wybor-stacku.md).
> **Trino is *not* part of v1.0.0** — DuckDB was chosen deliberately for a
> single-node lakehouse ([ADR 0008](docs/adr/0008-duckdb-vs-trino.md)); a Trino
> serving layer is a [v2.0 roadmap](#roadmap) item.
> Great Expectations is an **optional** dependency: it enriches the silver
> data-quality report, and the report falls back to native Spark metrics when GE
> is absent. The blocking gate itself is native Spark and always runs.

---

## Medallion architecture (bronze → silver → gold)

The lakehouse follows the **medallion** pattern — data is progressively refined
across three quality tiers, each materialized as Delta tables on MinIO.

| Tier       | Path                                  | Contents                                                                                  |
| ---------- | ------------------------------------- | ----------------------------------------------------------------------------------------- |
| 🥉 **Bronze** | `s3a://lakehouse/bronze/transactions` | Raw events **as-is** from Kafka + ingestion metadata (`ingestion_time`, `source_topic`, `_offset`). No business transformations. |
| 🥈 **Silver** | `s3a://lakehouse/silver/transactions` | Cleansed & conformed: deduped by `transaction_id`, typed, currencies normalized to PLN, ISO country codes, watermarked. Bad records routed to `silver/quarantine`. |
| 🥇 **Gold**   | `s3a://lakehouse/gold/*`              | Business-ready: aggregates (`daily_volume_by_country`, `merchant_category_kpi`, `account_velocity`), `fraud_signals`, and `scored_transactions` with `fraud_score`. |

> Why a lakehouse + medallion instead of a classic data warehouse?
> See [ADR 0001](docs/adr/0001-architektura-medalionowa.md).

---

## Fraud-detection model

Scoring is a **swappable seam** ([ADR 0006](docs/adr/0006-batch-scoring-ml-jako-udf.md)):
the gold job loads `models/fraud_model.pkl` and applies it to silver data as a
vectorized Spark `pandas_udf`.

**The pipeline runs without a trained artifact.** The `.pkl` is *not* committed
(it is git-ignored — artifacts do not belong in source control). When the file is
missing, `load_or_default()` falls back to `HeuristicFraudModel` — a
deterministic, dependency-free logistic scorer over the same engineered features.
Gold therefore always produces a `fraud_score`, and the stack is usable on a
fresh clone. On the synthetic data the heuristic is a strong baseline: the trained
model's PR-AUC on held-out data is close to the heuristic's (both well above the
fraud rate), with a small ROC-AUC edge for the trained model. The trainer records
both numbers so the comparison is visible on every run.

Train the real model (a scikit-learn `GradientBoostingClassifier`) either way:

```bash
# A) inside the stack — the Airflow DAG writes to the shared tp-models volume
docker compose --env-file "$TP_AIRFLOW_ENV" exec airflow-scheduler airflow dags trigger train_fraud_model

# B) locally — writes models/fraud_model.pkl next to the repo
pip install -r requirements-dev.txt
python -m lakehouse.ml.train_model --samples 60000 --model-path models/fraud_model.pkl
```

The trainer also writes `models/fraud_model.meta.json` (feature list, threshold,
ROC-AUC, and on the 25 % held-out split `pr_auc`, `heuristic_pr_auc` and
`holdout_positive_rate` (the PR-AUC of a no-skill predictor), plus reference quantiles). Those reference quantiles are what
[`lakehouse/drift.py`](lakehouse/drift.py) compares live scores against to report
**PSI / KS drift**; an example report lives in
[`docs/drift/drift_report.example.md`](docs/drift/drift_report.example.md).
The `train_fraud_model` DAG is scheduled `@weekly`; automatic retraining on a
drift signal is a [v1.2 roadmap](#roadmap) item.

Point the gold job at a different artifact with `GOLD_MODEL_PATH`. Note that
loading a pickle executes code — only ever load an artifact this project
produced (see [SECURITY.md](SECURITY.md)).

### Model limitations

Read every score in this repository with these limits in mind:

- **Synthetic data only.** The generator decides who is fraudulent with a few
  hand-written rules (foreign country/device, card-not-present channels, risky
  categories, larger amounts). Both the heuristic and the trained model learn or
  encode those same rules, so their metrics measure agreement with the
  generator, not the ability to catch real fraud. No real financial data was used
  to build, tune or evaluate anything here.
- **The default scorer is a heuristic, not a trained model.** Without
  `models/fraud_model.pkl` the gold job uses `HeuristicFraudModel`: a logistic
  formula with hand-picked weights. Its output is a risk score in `[0, 1]`, not a
  calibrated probability.
- **Weak on its own synthetic data.** In the reproducible demo below, threshold
  0.5 flags 24 of 402 transactions; 6 of them carry the synthetic fraud label, and
  6 of the 19 labelled frauds are caught (precision 25 %, recall 32 %). Mean score
  is 0.36 for labelled fraud against 0.18 for the rest.
- **Few, per-transaction features.** Amount (log PLN), hour, channel, category and
  a home-country flag. No account history, velocity, device reputation or
  sequence features go into the score (`account_velocity` and `fraud_signals` are
  separate gold tables for analysts).
- **Fixed threshold and FX rates.** `fraud_flag` uses 0.5 (`GOLD_FRAUD_THRESHOLD`)
  with no cost-based tuning; amounts are converted with fixed synthetic rates
  from `lakehouse/fx_rates.py`.
- **Drift needs a trained reference.** The heuristic has no training
  distribution, so the drift report shows `reference_n = 0` and the retraining
  policy marks both metrics as not comparable (a monitoring gap, not "stable").
- **Not a decision system.** Nothing here should block, approve or report a real
  payment or person.

---

## Repository layout

```
TransactPulse/
├── ingestion/        # Synthetic transaction generator + Kafka producer
├── streaming/        # PySpark Structured Streaming jobs (bronze)
├── lakehouse/        # Silver/gold transforms, data quality, ML scoring
├── orchestration/    # Airflow DAGs and config
├── analytics/        # SQL queries (DuckDB)
├── dashboard/        # Streamlit app
├── infra/            # docker-compose, topic creation, infra scripts
├── tests/            # Unit + Spark tests (spark_support.py gates the Spark ones)
├── docs/
│   ├── ARCHITECTURE.md
│   └── adr/          # Architecture Decision Records (MADR)
├── docker-compose.yml        # Full stack (includes infra/ + orchestration/)
├── requirements-dev.txt      # Fast test suite
├── requirements-spark.txt    # PySpark tests (needs a JDK)
├── CHANGELOG.md
├── SECURITY.md
├── LICENSE
└── README.md
```

---

## Quickstart

### Open the dashboard demo (no Docker or external services)

This mode uses a small, fixed synthetic Gold snapshot. It is illustrative data,
not output from the streaming pipeline or fraud model.

```bash
git clone https://github.com/Pawel123j/TransactPulse.git
cd TransactPulse
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt -r dashboard/requirements.txt
DEMO_MODE=synthetic streamlit run dashboard/app.py
```

Open <http://localhost:8501>. The banner identifies the data as a fixed synthetic
sample. The demo has no Kafka, Spark, MinIO, Airflow, or network dependency.

### Start the full streaming stack

Generate the private Airflow settings first. Full instructions and Docker
requirements are in [`HUMAN_ACTION_REQUIRED.md`](HUMAN_ACTION_REQUIRED.md) and
[`orchestration/README.md`](orchestration/README.md). Then start the services:

```bash
git clone https://github.com/Pawel123j/TransactPulse.git
cd TransactPulse

docker compose --env-file "$TP_AIRFLOW_ENV" up -d --build
```

This starts Kafka (KRaft) + Kafka UI, MinIO, the bronze Spark stream, a synthetic
transaction **generator**, Airflow, and the Streamlit **dashboard**. The full
stack requires Docker and substantially more memory and disk than the dashboard
demo.

| Service          | URL                          | Login                      |
| ---------------- | ---------------------------- | -------------------------- |
| 📊 Dashboard      | http://localhost:8501        | —                          |
| 🛠️ Airflow        | http://localhost:8088        | `admin` / generated private password          |
| 📨 Kafka UI       | http://localhost:8080        | —                          |
| 🪣 MinIO console  | http://localhost:9001        | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` z `infra/.env` (wymagane, brak wartości domyślnych) |

Then trigger the batch pipeline (or wait for the `@daily` schedule):

```bash
docker compose --env-file "$TP_AIRFLOW_ENV" exec airflow-scheduler airflow dags trigger medallion_pipeline
```

The generator feeds Kafka → bronze fills continuously; the DAG promotes
silver → gold → scoring → drift; the dashboard reads gold. First boot is slower
(image builds + Spark package downloads).

> Run slices standalone: [`infra/`](infra/README.md) (Kafka + MinIO),
> [`streaming/`](streaming/README.md) (bronze), [`orchestration/`](orchestration/README.md)
> (Airflow). Full architecture: [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).

> 🔐 The logins above are **development defaults published in this repository**.
> Keep the stack on localhost and read
> [Production & security considerations](#production--security-considerations)
> before doing anything else with it.

---

## Reproducible end-to-end demo (no Docker)

One command, from a clean checkout, pushes a fixed synthetic dataset through the
real project code (generator → Kafka wire format → bronze → silver with DQ gate
and quarantine → gold aggregates, rule signals and ML scoring → drift report →
DuckDB/dashboard SQL) and checks every result against
[`tests/fixtures/e2e_demo_expected.json`](tests/fixtures/e2e_demo_expected.json).

**Needs:** Linux or macOS, Python 3.11, a JDK 17 or 21 (`java` on `PATH`), `curl`,
`sha256sum` (macOS: `brew install coreutils`), and internet access to PyPI and
Maven Central on the first run. About 1.5 GB of disk for the virtualenv.

```bash
git clone https://github.com/Pawel123j/TransactPulse.git
cd TransactPulse
bash scripts/e2e-demo.sh            # PYTHON_BIN=/path/to/python3.11 if not on PATH
```

The script creates `.venv-e2e/`, installs `requirements-dev.txt` and
`requirements-spark.txt`, downloads the two Delta jars (checksums pinned, as in
CI) into `.cache/delta-jars/`, and runs
[`tests/test_e2e_demo.py`](tests/test_e2e_demo.py). It ends with
`E2E demo PASSED` and leaves the run in `.cache/e2e-demo/`: Delta tables under
`lakehouse/`, the data-quality and drift reports under `reports/`, and
`summary.json`. Both folders are git-ignored. The CI job `e2e-demo` runs the same
script on a fresh runner.

**Input** (all synthetic, see [`tests/e2e_demo_pipeline.py`](tests/e2e_demo_pipeline.py)):
400 generator transactions (seed `20261214`, fraud rate raised to 5 % so labels
exist) plus four hand-written scenarios, and the high-risk scenario delivered a
second time as a Kafka redelivery: 405 Kafka records in total.

**Expected results:**

| Stage | Expected |
| ----- | -------- |
| Bronze | 405 rows, every record as received |
| Silver | 402 rows: the redelivered record is deduplicated, a second silver run (MERGE) adds nothing |
| Quarantine | 2 rows: `demo-bad-amount` → `amount_in_range`, `demo-bad-currency` → `currency_allowed` |
| DQ gate | passes (exit code 0): no NULLs or duplicate ids, quarantine ratio 0.5 % |
| Gold aggregates | `daily_volume_by_country` sums to 402 transactions and 64 102.12 PLN, equal to silver |
| Scoring | 402 scored rows, model `heuristic`; each Spark UDF score equals the pure-Python scorer on the original record |
| Scenario `legit_local_grocery` (45.90 PLN, PL, POS, 12:30 UTC) | `fraud_score` 0.0378, not flagged, 0 rule signals |
| Scenario `high_risk_foreign_gambling` (2 500 USD = 9 875 PLN, US, ONLINE, 02:15 UTC) | `fraud_score` 0.8455, flagged, 5 of 5 rule signals, first row of the dashboard's top-scored panel |
| Flags at 0.5 | 24 flagged; 19 rows carry the synthetic fraud label; 6 flagged rows are labelled fraud |
| Drift | `reference_n = 0` (heuristic has no reference): both metrics not comparable, no retraining triggered |
| Serving (DuckDB) | KPI row: 402 transactions, 64 102.12 PLN, 19 labelled frauds, 11 countries; top-scored panel 24 rows |

**What it does not cover:** a running Kafka broker, MinIO/S3A, Spark Structured
Streaming checkpoints, Airflow scheduling and the Streamlit UI itself. The live
stack is exercised by the `docker-build` CI job
(`scripts/test-live-container.sh`) and the `e2e` workflow
(`infra/integration-test.sh`), described below.

If you change the generator, the rules or the model on purpose, regenerate the
expected file and review the diff before committing:

```bash
.venv-e2e/bin/python -m tests.e2e_demo_pipeline /tmp/tp-e2e --write-expected
git diff tests/fixtures/e2e_demo_expected.json
```

---

## End-to-end verification (requires a local Docker daemon)

> ⚠️ **The full Compose run is not covered by the dashboard demo test.** CI
> validates the compose files and builds the application images; the live run
> below is a **manual procedure** to execute on a machine with Docker. Treat it
> as unverified until you have run it.
> Budget ~15 GB of disk and 8 GB of RAM — Spark, Airflow, Kafka and MinIO all run
> side by side.

### Option A — scripted

```bash
./infra/integration-test.sh
```

It brings the stack up, waits for bronze to fill, triggers `medallion_pipeline`,
and asserts that the gold table `daily_volume_by_country` is non-empty via
DuckDB. A non-zero exit code means the pipeline did not produce gold data.

### Option B — step by step

**1 · Start everything**

```bash
docker compose --env-file "$TP_AIRFLOW_ENV" up -d --build     # first boot is slow: image builds + Spark jars
docker compose --env-file "$TP_AIRFLOW_ENV" ps                # every service should be Up / healthy
```

**2 · Confirm the producer is emitting** — the `generator` service runs
continuously; there is nothing extra to start.

```bash
docker compose --env-file "$TP_AIRFLOW_ENV" logs -f generator | head -30    # "produced N transactions ..."
```

Prefer a standalone burst instead of the long-running service?

```bash
pip install -r ingestion/requirements.txt
./infra/smoke-test.sh 20         # generator → Kafka → CLI consumer round-trip
```

**3 · Kafka UI** → <http://localhost:8080> — topic `transactions.raw` exists with
3 partitions and a rising message count.

**4 · MinIO console** → <http://localhost:9001> (`MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` z `infra/.env` (wymagane, brak wartości domyślnych))
— bucket `lakehouse`, prefix `bronze/transactions/` filling with Delta files plus
a `_delta_log/`. If bronze stays empty, check `docker compose --env-file "$TP_AIRFLOW_ENV" logs spark-bronze`.

**5 · Run the batch path in Airflow** → <http://localhost:8088> (`admin` / generated private password)

```bash
docker compose --env-file "$TP_AIRFLOW_ENV" exec airflow-scheduler airflow dags unpause medallion_pipeline
docker compose --env-file "$TP_AIRFLOW_ENV" exec airflow-scheduler airflow dags trigger medallion_pipeline
docker compose --env-file "$TP_AIRFLOW_ENV" exec airflow-scheduler airflow dags list-runs -d medallion_pipeline
```

In the UI, the graph view should turn green for
`silver → data_quality_gate → gold_aggregates → fraud_scoring → drift`. A red
`data_quality_gate` is a *feature*, not a bug: promotion to gold is blocked when
the silver quality ratio falls under the threshold
([ADR 0005](docs/adr/0005-data-quality-i-kwarantanna.md)).

**6 · Inspect the medallion layers** — in the MinIO console (or `mc ls`):

| Layer | Prefix | Expect |
| ----- | ------ | ------ |
| 🥉 Bronze | `lakehouse/bronze/transactions/` | raw events, partitioned by `ingestion_date` |
| 🥈 Silver | `lakehouse/silver/transactions/` | deduped, typed, `amount_pln` present |
| 🥈 Quarantine | `lakehouse/silver/quarantine/` | rejected records + `dq_errors` |
| 🥇 Gold | `lakehouse/gold/…` | `daily_volume_by_country`, `merchant_category_kpi`, `account_velocity`, `fraud_signals`, `scored_transactions` |

Query gold with SQL from the host:

```bash
pip install -r requirements-dev.txt
S3_ENDPOINT=http://localhost:9000 S3_ACCESS_KEY="$MINIO_ROOT_USER" \
S3_SECRET_KEY="$MINIO_ROOT_PASSWORD" LAKEHOUSE_BUCKET=lakehouse \
python -m analytics.duckdb_query
```

**7 · Dashboard** → <http://localhost:8501> — the KPI row shows a transaction
count > 0, the volume/trend charts render, and the *Fraud signals & ML scoring*
panel lists scored transactions with a `fraud_score` between 0 and 1.

**8 · Confirm fraud scoring specifically**

```bash
docker compose --env-file "$TP_AIRFLOW_ENV" exec airflow-scheduler \
  airflow tasks states-for-dag-run medallion_pipeline <run_id>   # fraud_scoring = success
```

Then check `gold/scored_transactions` in the dashboard or via DuckDB: a
populated `fraud_score` column plus a non-empty `fraud_signals` table means the
model (trained artifact, or the heuristic fallback) ran end to end. Reports land
in the `tp-reports` volume — data quality and PSI/KS drift, mirrored by the
dashboard's last two panels.

**Teardown**

```bash
docker compose --env-file "$TP_AIRFLOW_ENV" down -v           # -v also drops the lakehouse + Airflow volumes
```

See [`infra/README.md`](infra/README.md) for the networking model and for running
individual slices of the stack.

---

## Tests & quality gates

```bash
# fast suite (no JVM needed) — same installs as the CI `test` job; without the
# dashboard requirements, tests/test_dashboard_runtime.py fails to import streamlit
pip install -r requirements-dev.txt -r dashboard/requirements.txt
pytest -q

# Spark transformation and transport tests — needs JDK 17 (as in CI); on JDK 21 the
# Arrow-based pandas_udf tests fail with "sun.misc.Unsafe ... not available"
pip install -r requirements-spark.txt
TP_REQUIRE_SPARK=1 pytest -q tests/test_bronze_transform.py \
    tests/test_silver_transform.py tests/test_gold_aggregates.py tests/test_delta_pipeline.py

# lint, format and security
ruff check . && ruff format --check .
bandit -c pyproject.toml -r analytics dashboard ingestion lakehouse orchestration streaming
```

`TP_REQUIRE_SPARK=1` turns "PySpark missing" from a skip into a hard failure, so
the Spark tests can never pass silently in CI (see
[`tests/spark_support.py`](tests/spark_support.py)).

**What CI runs** ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)):

| Job | Checks |
| --- | ------ |
| `lint` | `ruff check` + `ruff format --check` |
| `test` | `pytest -q` — fast tests; optional integrations skip when their dependencies are absent |
| `spark-tests` | Python 3.11 + Java 21 + Spark 4.2.0/Delta 4.5.0; transformations, NULL quarantine, actual Delta writes and replay in a fresh JVM |
| `e2e-demo` | `scripts/e2e-demo.sh` on a clean runner: synthetic data through every main component, results compared with `tests/fixtures/e2e_demo_expected.json` |
| `security` | bandit — Python SAST (blocking) · gitleaks — secret scanning over the full history (blocking) |
| `docker-build` | Compose validation; jobs/dashboard/MinIO/Airflow builds; writable report/model volumes; real Kafka → S3A/Delta → DuckDB/Streamlit test, checkpoint restart and storage outage |
| `airflow-dags` | Real Airflow DAG import and serialization; scheduling is a separate acceptance step |

---

## Production & security considerations

This is a **local, development-grade** stack for a portfolio project, tuned for
`docker compose --env-file "$TP_AIRFLOW_ENV" up` on one machine. Everything below is deliberately *not*
production-hardened — knowing the gap is part of the exercise. Full write-up in
[SECURITY.md](SECURITY.md).

| Area | In this repo (dev) | What production needs |
| ---- | ------------------ | --------------------- |
| **Credentials** | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` z `infra/.env` (wymagane, brak wartości domyślnych) defaults, overridable via env vars; `infra/.env` is git-ignored | No credentials in code, compose files or images — a secret manager (Vault, AWS Secrets Manager, Kubernetes secrets) with rotation and per-service identities |
| **Kafka** | `PLAINTEXT` listener, no auth, broker reachable only on the compose network | TLS in transit + SASL/mTLS authentication, per-topic ACLs, quotas |
| **Object store** | Separate Gold reader and pipeline writer on a dedicated local MinIO instance | Scoped IAM policies per job (bronze writer ≠ gold reader), least-privilege prefixes, server-side encryption, versioning, retention/legal hold |
| **Containers** | Vendor images, jobs run as the `spark` user, Airflow uses a configured UID and socket group | Non-root users everywhere, read-only root filesystems, dropped capabilities, `no-new-privileges`, pinned digests, resource limits |
| **Airflow → Docker** | The scheduler mounts the host Docker socket so `DockerOperator` can launch Spark jobs — effectively host root | A Kubernetes executor (or a remote Docker API with mTLS) instead of the socket |
| **Exposure** | Dashboard (8501), Airflow (8088, generated private password), Kafka UI (8080) and MinIO console (9001) published on localhost with dev logins | Nothing public without authentication: SSO/OIDC in front of Airflow and Streamlit, private networking, an ingress/WAF, audit logging |
| **Data** | 100 % synthetic, no PII | Real transaction data is regulated (PCI-DSS/GDPR): encryption at rest and in transit, tokenized PAN/account identifiers, field-level access control, retention limits, lineage and audit trails |
| **Model artifact** | `pickle` with a `.sig` checked before load; plain SHA-256 unless `TRANSACTPULSE_MODEL_HMAC_KEY` is set (not set by compose/DAGs), so it guards against corruption, not tampering | Unpickling executes code: signed artifacts from a model registry (HMAC/asymmetric), read-only model mounts for scoring |
| **Supply chain** | bandit, gitleaks and `pip-audit` all block CI; Dependabot opens weekly update PRs | A second scanner (Trivy — see SECURITY.md), SBOM generation, pinned and signed base images, a blocking image-CVE gate |

> ⚠️ **Do not expose this stack to an untrusted network.** The default
> credentials are public knowledge — they exist so the demo starts in one
> command.

---

## Roadmap

**Portfolio status:** the repository contains the eight implementation stages below.
The offline dashboard is a quick way to review the UI; the full data platform
still requires a local Compose run for end-to-end verification.

- [x] **Stage 1 — Repository foundation & architecture** — structure, README, initial ADRs.
- [x] **Stage 2 — Synthetic transaction generator** — realistic producer → Kafka ([ingestion/](ingestion/README.md)).
- [x] **Stage 3 — Infrastructure** — Kafka (KRaft) + MinIO in Docker ([infra/](infra/README.md)).
- [x] **Stage 4 — Bronze layer** — Spark Structured Streaming → Delta on MinIO ([streaming/](streaming/README.md)).
- [x] **Stage 5 — Silver layer** — cleansing, dedup, data-quality gates, quarantine ([lakehouse/](lakehouse/README.md)).
- [x] **Stage 6 — Gold layer & ML** — aggregates + fraud scoring + drift metrics ([lakehouse/](lakehouse/README.md)).
- [x] **Stage 7 — Orchestration & query** — Airflow DAG ([orchestration/](orchestration/README.md)) + DuckDB ([analytics/](analytics/README.md)).
- [x] **Stage 8 — Dashboard, tests, CI** — Streamlit ([dashboard/](dashboard/README.md)), full compose, GitHub Actions, security scanning.

**Next up** — deliberately *not* in v1.0.0, to keep the stack small enough to run
on one laptop:

| Release | Scope |
| ------- | ----- |
| **v1.1** | Prometheus + Grafana for stack metrics · MLflow for experiment tracking · a dedicated data-quality dashboard fed by the quarantine table · SBOM generation · signed and pinned container base images · a Trivy scan alongside pip-audit |
| **v1.2** | Automatic model retraining triggered by the drift signal · a model registry · Confluent Schema Registry + Avro on the wire ([ADR 0003](docs/adr/0003-format-serializacji.md)) · alerting on DQ-gate and DAG failures |
| **v2.0** | Trino as a distributed serving layer ([ADR 0008](docs/adr/0008-duckdb-vs-trino.md)) · horizontal scale-out of the Spark jobs · cloud / Kubernetes deployment (Terraform + Helm) |

---

## Architecture Decision Records

Significant technical decisions are captured as [ADRs](docs/adr/) in the
[MADR](https://adr.github.io/madr/) format:

| ADR | Title |
| --- | ----- |
| [0000](docs/adr/0000-template.md) | ADR template (MADR) |
| [0001](docs/adr/0001-architektura-medalionowa.md) | Medallion lakehouse architecture |
| [0002](docs/adr/0002-wybor-stacku.md) | Technology stack selection |
| [0003](docs/adr/0003-format-serializacji.md) | Wire serialization format (JSON now, Avro-ready) |
| [0004](docs/adr/0004-strategia-checkpoint-i-exactly-once.md) | Checkpointing & exactly-once for bronze ingest |
| [0005](docs/adr/0005-data-quality-i-kwarantanna.md) | Data quality gates & quarantine for silver |
| [0006](docs/adr/0006-batch-scoring-ml-jako-udf.md) | Batch ML fraud scoring as a Spark UDF |
| [0007](docs/adr/0007-airflow-vs-prefect.md) | Orchestration with Apache Airflow |
| [0008](docs/adr/0008-duckdb-vs-trino.md) | DuckDB query engine for gold analytics |

---

## What this project demonstrates

For recruiters and reviewers, TransactPulse is designed to prove hands-on command
of: **real-time streaming** (Kafka + Spark Structured Streaming), **lakehouse &
medallion** modeling (Delta Lake), **data quality** engineering (a native Spark
gate + quarantine, reported through a Great Expectations suite),
**orchestration** (Airflow), **ML integration** (batch scoring + drift
detection), **secure-by-default engineering habits** (SAST, secret scanning,
documented threat surface — see [SECURITY.md](SECURITY.md)), and **idempotent,
containerized, reproducible** infrastructure (`docker compose --env-file "$TP_AIRFLOW_ENV" up`).

See [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) for the per-layer breakdown and
a competency map.

---

## License

All rights reserved. © 2026 Paweł Jankowicz. No use, copying, modification or distribution without written permission. See [LICENSE](LICENSE).

## Weryfikacja środowiska — 2026-10-17

Dodano `scripts/test-local.sh`: uruchamia istniejący smoke danych syntetycznych i rzeczywiste lokalne transformacje Spark bronze/silver/gold bez Kafka, MinIO i Airflow. Wymaga zależności dev/Spark oraz Javy 17; aktywuj swój venv, ustaw `JAVA_HOME` i uruchom `bash scripts/test-local.sh`. Wynik: 14 PASS. Wcześniejszy pełny zestaw środowiska: 156 PASS; to inny zakres, nie suma nowych testów.

Pobranie wskazanego oficjalnego obrazu MinIO pozostało niedostępne. Upstream informuje, że repozytorium community nie jest już utrzymywane, dystrybucja jest źródłowa, a stare binaria nie otrzymują aktualizacji. Nie zastąpiono obrazu niezweryfikowanym mirror-em. Test lokalny nie potwierdza S3, Kafka, Delta storage, Airflow ani całego klastra. Przed pełnym wdrożeniem trzeba wybrać utrzymywany magazyn zgodny z S3 i wykonać integrację, backup/restore i kontrolę metryk na reprezentatywnych danych. Nie wdrożono produkcji.

## Walidacja etapu 2 — 2026-10-18

Oba buildery Spark (streaming oraz silver/gold) zachowują TLS dla endpointu HTTPS zamiast wymuszać `fs.s3a.connection.ssl.enabled=false`. Niepoprawny schemat, credentials w URL, ścieżka, query i niepoprawny port są odrzucane. `pytest -q tests/test_s3_transport.py tests/test_config.py`: 18 PASS; Ruff PASS. To test konfiguracji builderów, nie dowód negocjacji TLS z serwerem.

Dodatkowa walidacja 2026-10-19 wykryła i naprawiła dwa rzeczywiste błędy scoringu: brak distutils dla Spark 3.5 na Pythonie 3.12 (w requirements-spark.txt dodano setuptools) oraz nierozpoznawaną sygnaturę pandas UDF (jawny kontrakt SCALAR). Nowy test w test_gold_aggregates.py wykonuje scoring w workerze Spark; 12 testów scoringu/agregacji PASS. pip-audit zainstalowanego środowiska Python: 0 zgłoszeń.

`tests/test_live_pipeline.py` to test opt-in rzeczywistych Kafka, MinIO/S3A i Delta. Wymaga TP_LIVE_INTEGRATION=1, TP_TEST_BUCKET wskazującego **nowy prywatny bucket tp-stage2-<32 znaki UUID hex>**, TP_TEST_JARS (lista zgodnych jarów rozdzielona przecinkami), KAFKA_BOOTSTRAP_SERVERS, S3_ENDPOINT, S3_ACCESS_KEY i S3_SECRET_KEY. Przygotuj te zasoby wyłącznie w izolowanym środowisku i uruchom `python -m pytest -q tests/test_live_pipeline.py`. Caller odpowiada za utworzenie/usunięcie własnego bucketa; test tworzy i usuwa tylko swój losowy temat Kafka. Bez opt-in jest SKIPPED, a nie PASS.

Zwalidowany przebieg: 40 wiadomości Kafka → Delta Bronze w prawdziwym S3A → Silver → Gold/scoring → raport jakości i driftu; ponowne uruchomienie checkpointu i MERGE nie dubluje danych; rzeczywista odmowa połączenia S3A propaguje błąd zamiast pustego wyniku. Wykorzystano Spark 3.5.9, Delta 3.2.1, Kafka 3.8.0, JDK 17 i Python 3.12. Pełne wdrożenie compose (inne przypięte wersje), Airflow, dashboard/DuckDB i produkcyjny TLS nie są objęte tym wynikiem. DuckDB nie pobrał oficjalnego rozszerzenia httpfs (extensions.duckdb.org: HTTP 403). Nie obchodzono polityki sieciowej. Projekt nadal pozostaje PARTIAL. Ograniczenia środowiskowe i logi zapisano w raporcie etapu 2.
