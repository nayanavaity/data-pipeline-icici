# ICICI Bank Data Pipeline
### Python · GCP · BigQuery · Oracle · 2024

> **Role:** Chief Manager (IT) · ICICI Bank
> **Stack:** Python 3.11 · GCP (BigQuery, Cloud Storage, Cloud Scheduler) · Pandas · SQLAlchemy · Oracle
> **Mentioned in resume:** "Managed data project and created data pipeline" - ICICI Bank 2024

## Overview
Daily ETL pipeline that extracts Credit Card / UCJ transactional data
from Oracle, validates quality, transforms, and loads to GCP BigQuery
for Power BI dashboards and management reporting.

## Architecture
```
Oracle DB (UCJ)   →  Python ETL  →  GCP BigQuery  →  Power BI
  applications         validate       analytics          reports
  kyc_docs             transform      daily_summary      dashboard
  api_audit_log        load           kyc_summary
```

## Run
```bash
pip install pandas google-cloud-bigquery sqlalchemy

# Demo (no credentials needed - generates sample data)
python src/pipeline.py --mode demo

# Production
python src/pipeline.py --mode gcp --date 2024-06-09
```

## Pipeline Steps
1. **Extract** - Query Oracle UCJ DB (or demo data generator)
2. **Validate** - Quality checks (nulls, duplicates, approval rate sanity)
3. **Transform** - Enrich with derived fields, drop PII, create rollups
4. **Load** - GCP BigQuery (or CSV for demo)

## Results
| Before | After |
|--------|-------|
| Manual Excel reports weekly | Automated daily refresh |
| 5-7 day data lag | Under 2 hours |
| 3 hrs/week report prep | Fully automated |
