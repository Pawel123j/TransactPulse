"""Capture the README screenshots from a running full stack (see docs/screenshots).

Run after ``infra/integration-test.sh`` succeeded, with the stack still up:

    TP_ENV_FILE=/abs/settings/airflow.env python infra/capture_screenshots.py OUT_DIR

Uses an installed Chrome via Playwright (``channel="chrome"``). Every capture is
attempted independently; the exit code is the number of captures that failed.
Credentials come from the per-run settings file and are never printed.
"""

from __future__ import annotations

import json
import os
import sys
import urllib.request
from pathlib import Path

from playwright.sync_api import Page, sync_playwright

DASHBOARD = "http://127.0.0.1:8501"
AIRFLOW = "http://127.0.0.1:8088"
MINIO = "http://127.0.0.1:9001"
DAG = "medallion_pipeline"
VIEWPORT = {"width": 1440, "height": 900}


def read_env(path: str) -> dict[str, str]:
    env = {}
    for line in Path(path).read_text().splitlines():
        if "=" in line and not line.startswith("#"):
            key, value = line.split("=", 1)
            env[key] = value.strip().strip("'\"")
    return env


def airflow_token(password: str) -> str:
    req = urllib.request.Request(
        f"{AIRFLOW}/auth/token",
        data=json.dumps({"username": "admin", "password": password}).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:  # noqa: S310  # nosec B310
        return json.load(resp)["access_token"]


def latest_successful_run(token: str) -> str:
    req = urllib.request.Request(
        f"{AIRFLOW}/api/v2/dags/{DAG}/dagRuns?state=success&order_by=-start_date&limit=1",
        headers={"Authorization": f"Bearer {token}"},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:  # noqa: S310  # nosec B310
        return json.load(resp)["dag_runs"][0]["dag_run_id"]


def settle(page: Page, ms: int = 4000) -> None:
    page.wait_for_load_state("networkidle")
    page.wait_for_timeout(ms)


def dashboard_overview(page: Page, _: dict) -> None:
    page.goto(DASHBOARD)
    page.get_by_text("Volume by country").wait_for(timeout=120_000)
    settle(page, 6000)


def dashboard_fraud(page: Page, _: dict) -> None:
    page.get_by_text("Fraud signals & ML scoring").scroll_into_view_if_needed()
    page.mouse.wheel(0, -60)
    settle(page, 2000)


def airflow_dag(page: Page, ctx: dict) -> None:
    page.goto(f"{AIRFLOW}/dags/{DAG}/runs/{ctx['run_id']}")
    settle(page)
    graph = page.get_by_role("button", name="Graph")
    if graph.count():
        graph.first.click()
    else:
        page.goto(f"{AIRFLOW}/dags/{DAG}/runs/{ctx['run_id']}?mode=graph")
    settle(page, 6000)
    page.get_by_text("gold_aggregates").first.wait_for(timeout=30_000)


def airflow_runs(page: Page, ctx: dict) -> None:
    page.goto(f"{AIRFLOW}/dags/{DAG}/runs")
    settle(page)
    page.get_by_text(ctx["run_id"]).first.wait_for(timeout=30_000)


def minio_lakehouse(page: Page, ctx: dict) -> None:
    page.goto(f"{MINIO}/login")
    page.locator("#accessKey").fill(ctx["env"]["MINIO_ROOT_USER"])
    page.locator("#secretKey").fill(ctx["env"]["MINIO_ROOT_PASSWORD"])
    page.locator("button[type=submit]").click()
    settle(page, 2000)
    page.goto(f"{MINIO}/browser/lakehouse")
    page.get_by_text("silver").first.wait_for(timeout=30_000)
    settle(page, 2000)


CAPTURES = [
    ("dashboard-overview.png", dashboard_overview),
    ("dashboard-fraud.png", dashboard_fraud),
    ("airflow-dag.png", airflow_dag),
    ("airflow-runs.png", airflow_runs),
    ("minio-lakehouse.png", minio_lakehouse),
]


def main(out: Path) -> int:
    out.mkdir(parents=True, exist_ok=True)
    env = read_env(os.environ["TP_ENV_FILE"])
    passwords = json.loads(Path(env["AIRFLOW_AUTH_PASSWORDS_FILE"]).read_text())
    token = airflow_token(passwords["admin"])
    ctx = {"env": env, "run_id": latest_successful_run(token)}
    failures = 0
    with sync_playwright() as pw:
        browser = pw.chromium.launch(channel="chrome", headless=True)
        context = browser.new_context(viewport=VIEWPORT, device_scale_factor=1)
        # Airflow 3 UI reads the simple-auth-manager JWT from the _token cookie.
        context.add_cookies([{"name": "_token", "value": token, "url": AIRFLOW}])
        page = context.new_page()
        for name, capture in CAPTURES:
            try:
                capture(page, ctx)
                page.screenshot(path=str(out / name))
                print(f"OK   {name}")  # noqa: T201
            except Exception as exc:  # noqa: BLE001 -- report and continue with the next one
                failures += 1
                print(f"FAIL {name}: {type(exc).__name__}: {exc}")  # noqa: T201
                page.screenshot(path=str(out / f"debug-{name}"))
        browser.close()
    return failures


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1])))
