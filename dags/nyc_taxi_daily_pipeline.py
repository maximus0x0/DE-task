"""
NYC Taxi Daily Pipeline — Airflow DAG

Orchestrates the full dbt pipeline for NYC TLC Yellow Taxi data:
  1. Check source freshness (file existence for the logical date)
  2. Run dbt staging models
  3. Run dbt intermediate models
  4. Run dbt mart models
  5. Run dbt tests (fail DAG if any test fails)
  6. Notify success (log trip count + revenue)

Designed for daily runs and supports backfill via Airflow's logical_date.
"""

from __future__ import annotations

import logging
import os
import subprocess
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration — no hardcoded credentials
# ---------------------------------------------------------------------------
# Paths are resolved from env vars or sensible defaults.
# In production, set these via Airflow Variables or env vars.
DBT_PROJECT_DIR = os.environ.get(
    "DBT_PROJECT_DIR",
    "/opt/airflow/dbt/nyc_taxi_project",
)
DBT_PROFILES_DIR = os.environ.get(
    "DBT_PROFILES_DIR",
    "/opt/airflow/dbt/nyc_taxi_project",
)
DATA_DIR = os.environ.get(
    "NYC_TAXI_DATA_DIR",
    "/opt/airflow/data",
)
DUCKDB_PATH = os.environ.get(
    "DUCKDB_PATH",
    "/opt/airflow/nyc_taxi.duckdb",
)

# ---------------------------------------------------------------------------
# Default DAG args
# ---------------------------------------------------------------------------
default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
    "email_on_retry": False,
    "email": [os.environ.get("ALERT_EMAIL", "data-team@firmable.com")],
}


# ---------------------------------------------------------------------------
# Helper: run a dbt command and stream logs
# ---------------------------------------------------------------------------
def _run_dbt_command(args: list[str], description: str) -> str:
    """Execute a dbt CLI command as a subprocess.

    Raises AirflowFailException on non-zero exit code so Airflow
    marks the task as FAILED (not UP_FOR_RETRY for test failures).
    """
    cmd = [
        "dbt",
        *args,
        "--project-dir", DBT_PROJECT_DIR,
        "--profiles-dir", DBT_PROFILES_DIR,
    ]
    logger.info("Running: %s", " ".join(cmd))

    result = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        cwd=DBT_PROJECT_DIR,
        timeout=1800,  # 30 min safety timeout
    )

    # Log stdout/stderr regardless of outcome
    if result.stdout:
        logger.info("[dbt stdout] %s", result.stdout)
    if result.stderr:
        logger.warning("[dbt stderr] %s", result.stderr)

    if result.returncode != 0:
        raise AirflowFailException(
            f"dbt {description} failed (exit {result.returncode}):\n{result.stderr}"
        )

    return result.stdout


# ---------------------------------------------------------------------------
# Task callables
# ---------------------------------------------------------------------------
def check_source_freshness(**context) -> None:
    """Validate that the parquet file for the logical date's month exists.

    NYC TLC data is released monthly, so we check for the monthly parquet
    file corresponding to the DAG's logical_date. For backfill, this
    correctly checks the historical month.

    In a production Snowflake setup you would use dbt source freshness
    or an S3 sensor instead.
    """
    logical_date: datetime = context["logical_date"]
    year_month = logical_date.strftime("%Y-%m")
    expected_file = Path(DATA_DIR) / f"yellow_tripdata_{year_month}.parquet"

    logger.info("Checking for source file: %s", expected_file)

    if not expected_file.exists():
        raise AirflowFailException(
            f"Source file missing: {expected_file}. "
            f"Cannot proceed without data for {year_month}."
        )

    file_size_mb = expected_file.stat().st_size / (1024 * 1024)
    logger.info(
        "Source file found: %s (%.1f MB)", expected_file, file_size_mb
    )

    # Also run dbt source freshness for schema-level validation
    try:
        _run_dbt_command(["source", "freshness"], "source freshness")
    except AirflowFailException:
        logger.warning(
            "dbt source freshness check failed — continuing since file exists. "
            "This is expected for historical backfills where loaded_at_field "
            "may be older than the freshness threshold."
        )


def run_dbt_staging(**context) -> None:
    """Run dbt staging models only."""
    _run_dbt_command(
        ["run", "--select", "staging"],
        description="staging models",
    )


def run_dbt_intermediate(**context) -> None:
    """Run dbt intermediate models only."""
    _run_dbt_command(
        ["run", "--select", "intermediate"],
        description="intermediate models",
    )


def run_dbt_marts(**context) -> None:
    """Run dbt mart models only."""
    _run_dbt_command(
        ["run", "--select", "marts"],
        description="mart models",
    )


def run_dbt_tests(**context) -> None:
    """Run all dbt tests. Fails the DAG if any test fails.

    Uses AirflowFailException (not AirflowException) so that test
    failures are treated as hard failures, not retriable errors.
    This prevents bad data from being silently consumed downstream.
    """
    _run_dbt_command(
        ["test"],
        description="tests",
    )


def notify_success(**context) -> None:
    """Log a success summary with trip count and revenue for the day.

    Queries DuckDB directly for the daily stats from the mart layer.
    In production, this would send a Slack/email notification.
    """
    logical_date: datetime = context["logical_date"]
    trip_date = logical_date.strftime("%Y-%m-%d")

    try:
        import duckdb

        con = duckdb.connect(DUCKDB_PATH, read_only=True)
        result = con.execute(
            """
            SELECT
                trip_date,
                total_trips,
                total_fare,
                avg_fare,
                total_tips,
                tip_rate_pct
            FROM main.agg_daily_revenue
            WHERE trip_date = ?
            """,
            [trip_date],
        ).fetchone()
        con.close()

        if result:
            logger.info(
                "Pipeline SUCCESS for %s | "
                "Trips: %s | Revenue: $%.2f | "
                "Avg Fare: $%.2f | Tips: $%.2f | Tip Rate: %.1f%%",
                result[0],
                f"{result[1]:,}",
                result[2],
                result[3],
                result[4],
                result[5],
            )
        else:
            logger.info(
                "Pipeline SUCCESS for %s — no trips recorded for this date "
                "(may be normal for future dates during backfill).",
                trip_date,
            )

    except ImportError:
        logger.info(
            "Pipeline SUCCESS for %s — "
            "duckdb not installed, skipping stats query.",
            trip_date,
        )
    except Exception as exc:
        # Notification failure should not fail the pipeline
        logger.warning(
            "Pipeline SUCCESS for %s — "
            "could not fetch stats: %s",
            trip_date,
            exc,
        )


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------
with DAG(
    dag_id="nyc_taxi_daily_pipeline",
    description="Daily ETL pipeline for NYC Yellow Taxi data using dbt + DuckDB",
    default_args=default_args,
    schedule="0 2 * * *",  # Daily at 02:00 UTC
    start_date=datetime(2023, 1, 1),
    end_date=datetime(2023, 12, 31),
    catchup=True,  # Enable backfill for historical dates
    max_active_runs=1,  # Prevent concurrent runs on same DuckDB file
    tags=["nyc-taxi", "dbt", "duckdb", "daily"],
    doc_md=__doc__,
) as dag:

    t_check_freshness = PythonOperator(
        task_id="check_source_freshness",
        python_callable=check_source_freshness,
    )

    t_staging = PythonOperator(
        task_id="run_dbt_staging",
        python_callable=run_dbt_staging,
    )

    t_intermediate = PythonOperator(
        task_id="run_dbt_intermediate",
        python_callable=run_dbt_intermediate,
    )

    t_marts = PythonOperator(
        task_id="run_dbt_marts",
        python_callable=run_dbt_marts,
    )

    t_tests = PythonOperator(
        task_id="run_dbt_tests",
        python_callable=run_dbt_tests,
        # Tests should not retry — a test failure means bad data
        retries=0,
    )

    t_notify = PythonOperator(
        task_id="notify_success",
        python_callable=notify_success,
        # Notification is best-effort
        retries=0,
    )

    # Task dependencies — linear pipeline
    (
        t_check_freshness
        >> t_staging
        >> t_intermediate
        >> t_marts
        >> t_tests
        >> t_notify
    )
