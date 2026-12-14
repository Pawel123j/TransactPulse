"""Data access for the Streamlit dashboard.

Reads the gold Delta tables through DuckDB (reusing ``analytics.duckdb_query``)
and the per-run JSON reports (data quality, drift) from the shared reports volume.
Kept import-light. An *empty* gold table is real zero activity: KPIs read 0 and
row-level panels come back empty (the UI shows an informational message). A gold
table that cannot be opened, whether missing (fresh stack) or because storage is
unreachable, raises instead, and the app shows one "data unavailable" error rather
than zeros. Missing DQ/drift JSON reports return ``None`` (informational message).
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from analytics.duckdb_query import DuckDBConfig, connect, register_gold_views

if TYPE_CHECKING:  # pragma: no cover
    import pandas as pd


@dataclass(slots=True)
class DashboardConfig:
    """Dashboard data-source settings."""

    duckdb: DuckDBConfig
    reports_dir: str = "/reports"
    demo_mode: bool = False

    @classmethod
    def from_env(cls) -> DashboardConfig:
        return cls(
            duckdb=DuckDBConfig.from_env(),
            reports_dir=os.getenv("REPORTS_DIR", "/reports"),
            demo_mode=os.getenv("DEMO_MODE", "").strip().lower() == "synthetic",
        )


def open_gold(config: DashboardConfig):
    """Open a DuckDB connection with the gold tables registered as views."""
    con = connect(config.duckdb)
    try:
        if config.demo_mode:
            from dashboard.demo_data import register_demo_tables

            register_demo_tables(con)
        else:
            register_gold_views(con, config.duckdb)
    except Exception:
        con.close()
        raise
    return con


def query_df(con, sql: str) -> pd.DataFrame:
    """Run SQL without disguising unavailable/corrupt storage as zero activity."""
    return con.execute(sql).fetchdf()


def read_json_report(path: str | Path) -> dict[str, Any] | None:
    """Load a JSON report (DQ / drift), or ``None`` if missing/unreadable."""
    p = Path(path)
    if not p.exists():
        return None
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except (ValueError, OSError):  # pragma: no cover - defensive
        return None


# --- Query strings (pure; unit-testable) ------------------------------------ #

KPI_SQL = """
SELECT
    COALESCE(SUM(tx_count), 0)            AS total_tx,
    COALESCE(SUM(total_volume_pln), 0)   AS total_volume_pln,
    COALESCE(SUM(fraud_count), 0)        AS total_fraud,
    COUNT(DISTINCT country)              AS countries
FROM daily_volume_by_country
"""

VOLUME_BY_COUNTRY_SQL = """
SELECT country,
       SUM(tx_count)            AS tx_count,
       SUM(total_volume_pln)   AS total_volume_pln,
       SUM(fraud_count)        AS fraud_count
FROM daily_volume_by_country
GROUP BY country
ORDER BY total_volume_pln DESC
"""

DAILY_TREND_SQL = """
SELECT event_date,
       SUM(tx_count)    AS tx_count,
       SUM(fraud_count) AS fraud_count
FROM daily_volume_by_country
GROUP BY event_date
ORDER BY event_date
"""

CATEGORY_KPI_SQL = """
SELECT merchant_category, tx_count, fraud_count, fraud_rate, total_volume_pln
FROM merchant_category_kpi
ORDER BY fraud_rate DESC
"""

# ``IS TRUE`` instead of ``= TRUE``: Spark writes no min/max stats for boolean
# columns, and deltalake's Arrow dataset turns that into a ``fraud_flag >= null``
# fragment guarantee, so an equality filter pruned every file and this panel was
# empty on real pipeline output (found by tests/test_e2e_demo.py).
TOP_SCORED_SQL = """
SELECT transaction_id, account_id, amount_pln, country, merchant_category,
       ROUND(fraud_score, 4) AS fraud_score, is_fraud_label
FROM scored_transactions
WHERE fraud_flag IS TRUE
ORDER BY fraud_score DESC
LIMIT 50
"""

TOP_SIGNALS_SQL = """
SELECT transaction_id, account_id, amount_pln, country, channel,
       merchant_category, signal_count
FROM fraud_signals
WHERE signal_count >= 3
ORDER BY signal_count DESC, amount_pln DESC
LIMIT 50
"""
