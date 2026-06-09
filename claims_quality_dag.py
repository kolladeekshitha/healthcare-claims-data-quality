"""
dags/claims_quality_dag.py
Airflow DAG — Healthcare Claims Data Quality Pipeline
Orchestrates: ingest → validate → load → alert

NOTE: This DAG is for illustration and portfolio purposes.
      Run with Apache Airflow 2.x.
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator

# ── Default Args ──────────────────────────────────────────────────────────────
default_args = {
    "owner": "deekshitha.kolla",
    "depends_on_past": False,
    "email_on_failure": True,
    "email": ["deekshitha0121kolla@gmail.com"],
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

# ── Task Functions ────────────────────────────────────────────────────────────

def ingest_claims(**context):
    """Simulate pulling claims from S3 / source system."""
    print("Ingesting claims from S3 bucket: s3://claims-raw/2024/")
    # In production: use boto3 to read from S3, write to staging table
    context["ti"].xcom_push(key="record_count", value=25000)
    print("Ingested 25,000 records to staging.")


def validate_claims(**context):
    """Run data quality checks. Fail fast if critical issues found."""
    import json, os
    record_count = context["ti"].xcom_pull(key="record_count", task_ids="ingest_claims")
    print(f"Validating {record_count:,} records...")

    # Simulate validation results
    issues = {
        "null_member_ids": 12,
        "duplicate_claim_ids": 3,
        "invalid_status_values": 0,
        "negative_amounts": 0,
    }
    critical_failures = issues["duplicate_claim_ids"] + issues["null_member_ids"]
    context["ti"].xcom_push(key="validation_issues", value=json.dumps(issues))
    context["ti"].xcom_push(key="critical_failures", value=critical_failures)
    print(f"Validation complete. Critical failures: {critical_failures}")


def branch_on_validation(**context):
    """Route pipeline based on validation outcome."""
    failures = context["ti"].xcom_pull(key="critical_failures", task_ids="validate_claims")
    if failures == 0:
        return "load_to_snowflake"
    else:
        return "quarantine_records"


def quarantine_records(**context):
    """Write failed records to quarantine table for investigation."""
    print("Writing failed records to snowflake.claims_quarantine table...")
    # In production: filter df on failed checks, write to quarantine table


def load_to_snowflake(**context):
    """Load validated records to Snowflake staging layer."""
    print("Loading to snowflake.claims_staging.claims_raw...")
    # In production: use snowflake-connector-python or sqlalchemy


def run_dbt_models(**context):
    """Trigger dbt transformations on top of the loaded data."""
    print("Running: dbt run --models claims_staging claims_mart")
    # In production: use BashOperator or dbt Cloud API


def send_pipeline_alert(**context):
    """Send Slack/email summary of pipeline run."""
    issues = context["ti"].xcom_pull(key="validation_issues", task_ids="validate_claims")
    print(f"Pipeline complete. Issues found: {issues}")


# ── DAG Definition ────────────────────────────────────────────────────────────
with DAG(
    dag_id="healthcare_claims_quality_pipeline",
    default_args=default_args,
    description="Daily healthcare claims ingestion, validation, and Snowflake load",
    schedule_interval="0 6 * * *",   # Daily at 6 AM
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["healthcare", "claims", "data-quality"],
) as dag:

    start = EmptyOperator(task_id="start")

    ingest = PythonOperator(
        task_id="ingest_claims",
        python_callable=ingest_claims,
    )

    validate = PythonOperator(
        task_id="validate_claims",
        python_callable=validate_claims,
    )

    branch = BranchPythonOperator(
        task_id="branch_on_validation",
        python_callable=branch_on_validation,
    )

    quarantine = PythonOperator(
        task_id="quarantine_records",
        python_callable=quarantine_records,
    )

    load = PythonOperator(
        task_id="load_to_snowflake",
        python_callable=load_to_snowflake,
    )

    dbt_run = PythonOperator(
        task_id="run_dbt_models",
        python_callable=run_dbt_models,
    )

    alert = PythonOperator(
        task_id="send_pipeline_alert",
        python_callable=send_pipeline_alert,
        trigger_rule="none_failed_min_one_success",
    )

    end = EmptyOperator(task_id="end", trigger_rule="none_failed_min_one_success")

    # ── DAG Flow ──────────────────────────────────────────────────────────────
    start >> ingest >> validate >> branch
    branch >> quarantine >> alert >> end
    branch >> load >> dbt_run >> alert >> end
