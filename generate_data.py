"""
generate_data.py — Generates raw healthcare claims with intentional quality issues
"""
import pandas as pd
import numpy as np
import random
import os
from datetime import datetime, timedelta

random.seed(42)
np.random.seed(42)
os.makedirs("data", exist_ok=True)

DIAGNOSES = ["Diabetes", "Hypertension", "Asthma", "Heart Disease", "Depression", "COPD"]
PROCEDURES = ["Office Visit", "Lab Test", "Imaging", "Surgery", "Physical Therapy", "ER Visit"]
PROVIDERS = [f"Provider_{i:03d}" for i in range(1, 51)]
STATUSES = ["Approved", "Denied", "Pending"]

def rdate(start, end):
    return start + timedelta(days=random.randint(0, (end - start).days))

n = 20000
start, end = datetime(2023, 1, 1), datetime(2024, 12, 31)

records = {
    "claim_id":       [f"CLM{i:07d}" for i in range(1, n+1)],
    "member_id":      [f"MEM{random.randint(1,5000):06d}" for _ in range(n)],
    "service_date":   [rdate(start, end).strftime("%Y-%m-%d") for _ in range(n)],
    "diagnosis_code": [random.choice(DIAGNOSES) for _ in range(n)],
    "procedure_code": [random.choice(PROCEDURES) for _ in range(n)],
    "provider_id":    [random.choice(PROVIDERS) for _ in range(n)],
    "billed_amount":  np.round(np.random.lognormal(5.5, 1.2, n), 2),
    "allowed_amount": np.round(np.random.lognormal(5.0, 1.2, n), 2),
    "paid_amount":    np.round(np.random.lognormal(4.8, 1.2, n), 2),
    "claim_status":   [random.choices(STATUSES, weights=[75,15,10])[0] for _ in range(n)],
    "plan_type":      [random.choice(["HMO","PPO","EPO","HDHP"]) for _ in range(n)],
}

df = pd.DataFrame(records)

# Inject quality issues
df.loc[0:49, "claim_id"] = "CLM0000001"                    # duplicates
df.loc[50:74, "member_id"] = None                           # nulls
df.loc[75:84, "billed_amount"] = -500                       # negative amounts
df.loc[85:89, "claim_status"] = "UNKNOWN"                   # invalid status
df.loc[90:94, "service_date"] = "2099-01-01"                # future dates
df.loc[95:99, "paid_amount"] = df.loc[95:99, "billed_amount"] * 2  # paid > allowed

df.to_csv("data/claims_raw.csv", index=False)
print(f"Generated {len(df):,} raw claims with intentional quality issues -> data/claims_raw.csv")
