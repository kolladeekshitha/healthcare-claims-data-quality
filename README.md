# Healthcare Claims Data Quality Automation

A production-style data quality validation pipeline for healthcare claims ingestion — mirrors patterns used at CVS Health with AWS Glue, Snowflake, and Apache Airflow.

## Overview

This project implements automated data quality checks on incoming healthcare claims data before loading to Snowflake. Catches null violations, duplicates, schema drift, invalid values, and business rule failures — and routes records to quarantine when issues are found.

## Project Structure

```
healthcare-claims-data-quality/
├── data/                        # Raw input data (generated)
├── output/                      # Validation reports (JSON)
├── dags/
│   └── claims_quality_dag.py    # Airflow DAG definition
├── generate_data.py             # Synthetic data generator (with injected issues)
├── validate_claims.py           # Core validation engine
├── requirements.txt
└── README.md
```

## Setup & Run

```bash
pip install -r requirements.txt

# Generate raw data with intentional quality issues
python generate_data.py

# Run the validation pipeline
python validate_claims.py
```

## Validation Checks

| Check | Type |
|-------|------|
| Required columns present | Schema |
| Null values in non-nullable fields | Completeness |
| Duplicate claim IDs | Uniqueness |
| Invalid date formats / future dates | Validity |
| Negative or out-of-range amounts | Range |
| Invalid claim_status values | Conformity |
| Paid amount > allowed amount | Business Rule |
| Denied claims with paid_amount > 0 | Business Rule |

## Sample Output

```
── Running Claims Validation ──────────────────────
✅ [PASS] Schema: Required Columns
❌ [FAIL] Nulls: member_id — 25 null values
❌ [FAIL] Duplicates: claim_id — 50 duplicate claim IDs
❌ [FAIL] Date: service_date validity — 0 invalid, 5 future dates
❌ [FAIL] Range: billed_amount >= 0 — 10 values below minimum
❌ [FAIL] Values: claim_status — 5 unexpected values
✅ [PASS] Business Rule: Denied claims paid=0

── Summary: 10 checks, 5 failed ──
```

## Airflow DAG

`dags/claims_quality_dag.py` defines a production Airflow pipeline:

```
ingest_claims → validate_claims → branch_on_validation
                                        ├── load_to_snowflake → run_dbt_models → alert
                                        └── quarantine_records → alert
```

Scheduled daily at 6 AM. Branches to quarantine on critical failures, proceeds to Snowflake load on clean data.

## Tech Stack

- **Python**: pandas, numpy, json
- **Orchestration**: Apache Airflow 2.x (DAG included)
- **Warehouse Target**: Snowflake
- **Cloud**: AWS S3 + Glue (referenced in DAG)
- **Transformation**: dbt (referenced in DAG)
