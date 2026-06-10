"""
pipeline.py
===========
ICICI Bank Data Pipeline - Daily ETL Orchestrator
Role: Chief Manager (IT) - ICICI Bank - 2024
Author: Nayana Vaity

Runs daily via GCP Cloud Scheduler.
Extracts Credit Card / UCJ data from Oracle,
transforms it, and loads to GCP BigQuery.

Usage:
    python pipeline.py --mode demo
    python pipeline.py --mode gcp --date 2024-06-09
"""

import os
import sys
import argparse
import logging
import pandas as pd
from datetime import datetime, timedelta, date
from typing import Tuple
import random

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("icici.pipeline")

# Config from environment variables
GCP_PROJECT = os.getenv("GCP_PROJECT", "icici-analytics-prod")
BQ_DATASET  = os.getenv("BQ_DATASET",  "credit_card_analytics")
ORACLE_URL  = os.getenv("ORACLE_URL",  "oracle+cx_oracle://user:pass@host:1521/ucjdb")


# =============================================================
# STEP 1: EXTRACT
# =============================================================
def extract(run_date: date, mode: str) -> dict:
    """Extract data from Oracle UCJ database."""
    log.info("STEP 1/4 - Extracting data for %s...", run_date)

    if mode == "demo":
        return _generate_demo_data(run_date)

    try:
        from sqlalchemy import create_engine, text
        engine = create_engine(ORACLE_URL)
        frames = {}

        queries = {
            "applications": f"""
                SELECT application_id, card_type, channel, status,
                       credit_score, annual_income, city, state,
                       employment_type, created_date, updated_date
                FROM   ucj_applications
                WHERE  TRUNC(created_date) = DATE '{run_date}'
            """,
            "kyc_docs": f"""
                SELECT d.application_id, d.document_type,
                       d.verified, d.uploaded_date
                FROM   kyc_documents d
                WHERE  TRUNC(d.uploaded_date) = DATE '{run_date}'
            """,
            "api_metrics": f"""
                SELECT api_endpoint,
                       COUNT(*)                           AS call_count,
                       ROUND(AVG(response_time_ms), 2)   AS avg_ms,
                       MAX(response_time_ms)              AS max_ms,
                       SUM(CASE WHEN response_time_ms > 2000 THEN 1 ELSE 0 END) AS sla_breaches
                FROM   api_audit_log
                WHERE  TRUNC(call_timestamp) = DATE '{run_date}'
                GROUP  BY api_endpoint
            """,
        }

        with engine.connect() as conn:
            for name, sql in queries.items():
                frames[name] = pd.read_sql(text(sql), conn)
                log.info("  Extracted %s: %d rows", name, len(frames[name]))
        return frames

    except Exception as e:
        log.warning("Oracle failed (%s) - using demo data", e)
        return _generate_demo_data(run_date)


# =============================================================
# STEP 2: VALIDATE
# =============================================================
def validate(frames: dict) -> Tuple[bool, list]:
    """Data quality checks before loading."""
    log.info("STEP 2/4 - Validating data quality...")
    errors = []
    apps = frames.get("applications", pd.DataFrame())

    if apps.empty:
        log.warning("  No records for this date (possible holiday)")
        return True, []

    # Null checks on critical columns
    for col in ["application_id", "status", "created_date"]:
        if col in apps.columns:
            n = apps[col].isna().sum()
            if n > 0:
                errors.append(f"NULL in {col}: {n} rows")

    # Duplicate application IDs
    if "application_id" in apps.columns:
        dupes = apps["application_id"].duplicated().sum()
        if dupes > 0:
            errors.append(f"Duplicate application_ids: {dupes}")

    # Approval rate sanity check (5-80% expected range)
    if "status" in apps.columns and len(apps) > 0:
        rate = (apps["status"] == "APPROVED").mean() * 100
        if not (5 <= rate <= 80):
            errors.append(f"Unusual approval rate: {rate:.1f}% (expected 5-80%)")

    for e in errors:
        log.warning("  FAIL: %s", e)

    passed = len(errors) == 0
    if passed:
        log.info("  All quality checks PASSED (%d applications)", len(apps))
    return passed, errors


# =============================================================
# STEP 3: TRANSFORM
# =============================================================
def transform(frames: dict) -> dict:
    """Clean, enrich and prepare data for analytics."""
    log.info("STEP 3/4 - Transforming...")
    result = {}

    apps = frames.get("applications", pd.DataFrame()).copy()
    if not apps.empty:
        # Date/time features
        apps["created_date"] = pd.to_datetime(apps["created_date"])
        apps["date"]         = apps["created_date"].dt.date
        apps["hour"]         = apps["created_date"].dt.hour
        apps["day_of_week"]  = apps["created_date"].dt.day_name()

        # Derived flags
        apps["is_approved"] = (apps["status"] == "APPROVED")
        apps["is_rejected"] = (apps["status"] == "REJECTED")

        # Credit score bands
        if "credit_score" in apps.columns:
            apps["credit_band"] = pd.cut(
                apps["credit_score"].fillna(0),
                bins   = [0, 600, 700, 750, 800, 900],
                labels = ["Poor", "Fair", "Good", "Very Good", "Excellent"],
            )

        # Income bands
        if "annual_income" in apps.columns:
            apps["income_band"] = pd.cut(
                apps["annual_income"].fillna(0),
                bins   = [0, 300000, 600000, 1000000, 1500000, 99999999],
                labels = ["<3L", "3-6L", "6-10L", "10-15L", ">15L"],
            )

        # Drop PII before loading to analytics layer
        apps.drop(columns=["first_name","last_name","pan_number",
                            "mobile_number","email_address"],
                  errors="ignore", inplace=True)
        result["applications"] = apps
        log.info("  applications: %d rows transformed", len(apps))

    # KYC summary - aggregate to application level
    kyc = frames.get("kyc_docs", pd.DataFrame()).copy()
    if not kyc.empty:
        summary = kyc.groupby("application_id").agg(
            total_docs    = ("document_type", "count"),
            verified_docs = ("verified",      lambda x: (x == "Y").sum()),
        ).reset_index()
        summary["all_verified"] = (summary["total_docs"] == summary["verified_docs"])
        result["kyc_summary"] = summary
        log.info("  kyc_summary: %d applications", len(summary))

    # Daily rollup for management dashboard
    if "applications" in result:
        a = result["applications"]
        daily = a.groupby("date").agg(
            total       = ("application_id", "count"),
            approved    = ("is_approved",    "sum"),
            rejected    = ("is_rejected",    "sum"),
            avg_score   = ("credit_score",   "mean"),
        ).reset_index()
        daily["approval_pct"] = (daily["approved"] / daily["total"] * 100).round(1)
        result["daily_summary"] = daily
        log.info("  daily_summary: %d rows", len(daily))

    return result


# =============================================================
# STEP 4: LOAD
# =============================================================
def load(frames: dict, mode: str) -> None:
    """Load to GCP BigQuery (production) or CSV (demo)."""
    target = "GCP BigQuery" if mode == "gcp" else "CSV"
    log.info("STEP 4/4 - Loading to %s...", target)
    os.makedirs("output", exist_ok=True)

    for table, df in frames.items():
        if mode == "gcp":
            _load_bigquery(df, table)
        else:
            path = f"output/{table}.csv"
            df.to_csv(path, index=False)
            log.info("  Saved: %s (%d rows)", path, len(df))


def _load_bigquery(df: pd.DataFrame, table: str) -> None:
    try:
        from google.cloud import bigquery
        client   = bigquery.Client(project=GCP_PROJECT)
        table_id = f"{GCP_PROJECT}.{BQ_DATASET}.{table}"
        job_cfg  = bigquery.LoadJobConfig(write_disposition="WRITE_APPEND")
        job      = client.load_table_from_dataframe(df, table_id, job_config=job_cfg)
        job.result()
        log.info("  Loaded %d rows -> %s", len(df), table_id)
    except ImportError:
        log.warning("  google-cloud-bigquery not installed - saving CSV")
        df.to_csv(f"output/{table}.csv", index=False)


# =============================================================
# SUMMARY REPORT
# =============================================================
def print_summary(frames: dict, run_date: date, elapsed: float) -> None:
    apps = frames.get("applications", pd.DataFrame())
    print(f"\n{'='*60}")
    print(f"  ICICI BANK DATA PIPELINE SUMMARY")
    print(f"  Date: {run_date}  |  Duration: {elapsed:.1f}s")
    print(f"{'='*60}")

    if not apps.empty:
        total = len(apps)
        appr  = int(apps.get("is_approved", pd.Series(dtype=bool)).sum())
        rej   = int(apps.get("is_rejected",  pd.Series(dtype=bool)).sum())

        print(f"  Applications : {total:,}")
        print(f"  Approved     : {appr:,}  ({appr/total*100:.1f}%)")
        print(f"  Rejected     : {rej:,}  ({rej/total*100:.1f}%)")

        if "channel" in apps.columns:
            print(f"\n  By Channel:")
            for ch, n in apps["channel"].value_counts().items():
                print(f"    {ch:<15} {n:>5}  ({n/total*100:.1f}%)")

        if "card_type" in apps.columns:
            print(f"\n  By Card Type:")
            for ct, n in apps["card_type"].value_counts().items():
                print(f"    {ct:<15} {n:>5}")

    for name, df in frames.items():
        print(f"\n  Table: {name:<20} {len(df):,} rows loaded")
    print(f"{'='*60}\n")


# =============================================================
# DEMO DATA GENERATOR
# =============================================================
def _generate_demo_data(run_date: date) -> dict:
    rng = random.Random(42)
    n   = 120
    apps = [{
        "application_id": f"UCJ2024{i+100001}",
        "card_type":  rng.choices(["CORAL","PLATINUM","SAPPHIRO","EMERALDE","RUBYX"],
                                   weights=[40,25,15,12,8])[0],
        "channel":    rng.choices(["ONLINE","BRANCH","DSA","MOBILE_APP"],
                                   weights=[45,20,25,10])[0],
        "status":     rng.choices(["APPROVED","PENDING","REJECTED","UNDER_REVIEW"],
                                   weights=[45,28,18,9])[0],
        "credit_score":  rng.randint(580, 850),
        "annual_income": rng.randint(250000, 2000000),
        "city":       rng.choice(["Mumbai","Pune","Ahmedabad","Surat"]),
        "state":      "Maharashtra",
        "employment_type": rng.choice(["Salaried","Self-Employed","Business"]),
        "created_date": datetime.combine(run_date, datetime.min.time()) +
                        timedelta(hours=rng.randint(8,20), minutes=rng.randint(0,59)),
    } for i in range(n)]

    docs = []
    for a in apps[:80]:
        for doc in ["AADHAAR","PAN","SALARY_SLIP"][:rng.randint(1,3)]:
            docs.append({
                "application_id": a["application_id"],
                "document_type":  doc,
                "verified":       "Y" if rng.random() > 0.1 else "N",
                "uploaded_date":  a["created_date"],
            })

    return {
        "applications": pd.DataFrame(apps),
        "kyc_docs":     pd.DataFrame(docs),
    }


# =============================================================
# MAIN
# =============================================================
def main():
    parser = argparse.ArgumentParser(description="ICICI Bank Data Pipeline")
    parser.add_argument("--mode", choices=["demo","gcp","csv"], default="demo")
    parser.add_argument("--date", default=str(date.today()))
    args = parser.parse_args()

    run_date = date.fromisoformat(args.date)
    log.info("ICICI BANK ETL  |  Mode: %s  |  Date: %s", args.mode.upper(), run_date)

    start = datetime.now()

    raw        = extract(run_date, args.mode)
    ok, errors = validate(raw)
    if not ok:
        log.error("Pipeline stopped - validation failures: %s", errors)
        sys.exit(1)

    transformed = transform(raw)
    load(transformed, args.mode)

    elapsed = (datetime.now() - start).total_seconds()
    print_summary(transformed, run_date, elapsed)
    log.info("Pipeline completed in %.1fs", elapsed)


if __name__ == "__main__":
    main()
