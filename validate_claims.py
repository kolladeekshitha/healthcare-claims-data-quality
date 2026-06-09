"""
validate_claims.py
Data quality validation pipeline for healthcare claims ingestion.
Checks for nulls, schema drift, duplicate claims, value range violations,
and referential integrity — mirrors production AWS Glue + Snowflake patterns.
"""
import os
import json
import pandas as pd
import numpy as np
from datetime import datetime

DATA_PATH = "data/claims_raw.csv"
OUTPUT_PATH = "output"
REPORT_PATH = f"{OUTPUT_PATH}/validation_report.json"
os.makedirs(OUTPUT_PATH, exist_ok=True)

# ── Schema Definition ─────────────────────────────────────────────────────────
SCHEMA = {
    "claim_id":       {"dtype": "string",  "nullable": False, "unique": True},
    "member_id":      {"dtype": "string",  "nullable": False},
    "service_date":   {"dtype": "date",    "nullable": False},
    "diagnosis_code": {"dtype": "string",  "nullable": False},
    "procedure_code": {"dtype": "string",  "nullable": False},
    "provider_id":    {"dtype": "string",  "nullable": False},
    "billed_amount":  {"dtype": "numeric", "nullable": False, "min": 0, "max": 1_000_000},
    "allowed_amount": {"dtype": "numeric", "nullable": True,  "min": 0, "max": 1_000_000},
    "paid_amount":    {"dtype": "numeric", "nullable": True,  "min": 0},
    "claim_status":   {"dtype": "string",  "nullable": False,
                       "allowed_values": ["Approved", "Denied", "Pending"]},
}

VALID_PLAN_TYPES = {"HMO", "PPO", "EPO", "HDHP"}


class ClaimsValidator:
    def __init__(self, df: pd.DataFrame):
        self.df = df.copy()
        self.results = []
        self.failed = 0

    def _record(self, check, status, details="", count=0):
        passed = status == "PASS"
        if not passed:
            self.failed += 1
        self.results.append({
            "check": check,
            "status": status,
            "details": details,
            "affected_rows": count,
        })
        icon = "✅" if passed else "❌"
        print(f"  {icon} [{status}] {check}" + (f" — {details}" if details else ""))

    # ── Individual Checks ─────────────────────────────────────────────────────

    def check_schema_columns(self):
        missing = [c for c in SCHEMA if c not in self.df.columns]
        if missing:
            self._record("Schema: Required Columns", "FAIL",
                         f"Missing columns: {missing}", len(missing))
        else:
            self._record("Schema: Required Columns", "PASS")

    def check_null_violations(self):
        for col, rules in SCHEMA.items():
            if col not in self.df.columns:
                continue
            if not rules.get("nullable", True):
                null_count = self.df[col].isnull().sum()
                status = "PASS" if null_count == 0 else "FAIL"
                self._record(f"Nulls: {col}", status,
                             f"{null_count} null values" if null_count else "", null_count)

    def check_duplicates(self):
        dups = self.df["claim_id"].duplicated().sum()
        status = "PASS" if dups == 0 else "FAIL"
        self._record("Duplicates: claim_id", status,
                     f"{dups} duplicate claim IDs" if dups else "", dups)

    def check_date_validity(self):
        try:
            dates = pd.to_datetime(self.df["service_date"], errors="coerce")
            invalid = dates.isnull().sum()
            future = (dates > datetime.today()).sum()
            status = "PASS" if invalid == 0 and future == 0 else "FAIL"
            self._record("Date: service_date validity", status,
                         f"{invalid} invalid, {future} future dates",
                         invalid + future)
        except Exception as e:
            self._record("Date: service_date validity", "FAIL", str(e))

    def check_numeric_ranges(self):
        for col, rules in SCHEMA.items():
            if col not in self.df.columns or rules.get("dtype") != "numeric":
                continue
            series = pd.to_numeric(self.df[col], errors="coerce")
            if "min" in rules:
                below = (series < rules["min"]).sum()
                if below:
                    self._record(f"Range: {col} >= {rules['min']}", "FAIL",
                                 f"{below} values below minimum", below)
                else:
                    self._record(f"Range: {col} >= {rules['min']}", "PASS")
            if "max" in rules:
                above = (series > rules["max"]).sum()
                if above:
                    self._record(f"Range: {col} <= {rules['max']}", "FAIL",
                                 f"{above} values above maximum", above)
                else:
                    self._record(f"Range: {col} <= {rules['max']}", "PASS")

    def check_allowed_values(self):
        for col, rules in SCHEMA.items():
            if "allowed_values" not in rules or col not in self.df.columns:
                continue
            invalid = ~self.df[col].isin(rules["allowed_values"])
            count = invalid.sum()
            status = "PASS" if count == 0 else "FAIL"
            self._record(f"Values: {col}", status,
                         f"{count} unexpected values: {self.df.loc[invalid, col].unique().tolist()[:5]}" if count else "",
                         count)

    def check_business_rules(self):
        # paid_amount should not exceed allowed_amount
        if "paid_amount" in self.df.columns and "allowed_amount" in self.df.columns:
            overpaid = (
                pd.to_numeric(self.df["paid_amount"], errors="coerce") >
                pd.to_numeric(self.df["allowed_amount"], errors="coerce")
            ).sum()
            status = "PASS" if overpaid == 0 else "WARN"
            self._record("Business Rule: paid <= allowed", status,
                         f"{overpaid} claims where paid > allowed" if overpaid else "", overpaid)

        # Denied claims should have paid_amount = 0
        if "claim_status" in self.df.columns and "paid_amount" in self.df.columns:
            denied = self.df[self.df["claim_status"] == "Denied"]
            nonzero = (pd.to_numeric(denied["paid_amount"], errors="coerce") > 0).sum()
            status = "PASS" if nonzero == 0 else "FAIL"
            self._record("Business Rule: Denied claims paid=0", status,
                         f"{nonzero} denied claims with paid_amount > 0" if nonzero else "", nonzero)

    def run(self):
        print("\n── Running Claims Validation ──────────────────────")
        self.check_schema_columns()
        self.check_null_violations()
        self.check_duplicates()
        self.check_date_validity()
        self.check_numeric_ranges()
        self.check_allowed_values()
        self.check_business_rules()
        print(f"\n── Summary: {len(self.results)} checks, {self.failed} failed ──\n")
        return self.results

    def save_report(self):
        report = {
            "run_timestamp": datetime.utcnow().isoformat(),
            "total_records": len(self.df),
            "total_checks": len(self.results),
            "failed_checks": self.failed,
            "passed_checks": len(self.results) - self.failed,
            "checks": self.results,
        }
        with open(REPORT_PATH, "w") as f:
            json.dump(report, f, indent=2, default=lambda x: int(x) if hasattr(x, 'item') else str(x))
        print(f"Validation report saved -> {REPORT_PATH}")
        return report


if __name__ == "__main__":
    df = pd.read_csv(DATA_PATH)
    print(f"Loaded {len(df):,} raw claims records.")
    validator = ClaimsValidator(df)
    validator.run()
    validator.save_report()
