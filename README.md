# AWS S3 Data Pipeline

A lightweight ETL pipeline built with Python and boto3 that moves data through a structured S3 zone architecture — raw → processed → report.

---

## What This Pipeline Does

```
[Generate raw data]
        ↓
[Upload to S3 — raw/]          ← landing zone
        ↓
[Download + clean + enrich]    ← transformation layer
        ↓
[Upload to S3 — processed/]    ← processed zone
        ↓
[Read back + summarise]
        ↓
[Upload JSON report to S3 — reports/]
```

Each run is timestamped with a unique `RUN_ID`, so multiple pipeline runs don't overwrite each other — same pattern used in production data lakes.

---

## Data Quality Steps

The raw dataset intentionally contains dirty records to simulate real-world ingestion:

| Issue | Fix Applied |
|---|---|
| Negative prices | Removed |
| Zero quantity orders | Removed |
| Unparseable dates (`9999-99-99`) | Removed |
| Missing review scores | Imputed with median |

All fixes are counted and logged to the JSON report — so you always know what changed between raw and processed.

---

## S3 Zone Structure

```
talha-pipeline-demo/
├── raw/
│   └── orders_YYYYMMDD_HHMMSS.csv       ← untouched source data
├── processed/
│   └── orders_clean_YYYYMMDD_HHMMSS.csv ← cleaned + enriched
└── reports/
    └── summary_YYYYMMDD_HHMMSS.json     ← run summary + data quality log
```

---

## Stack

- **Python** — pandas, NumPy, boto3, python-dotenv
- **AWS S3** — storage, zone separation, object listing
- **boto3** — S3 client, `put_object`, `get_object`, `list_objects_v2`

---

## Setup

**1. Clone and install**
```bash
git clone https://github.com/talhaamin026/s3-pipeline.git
cd s3-pipeline
pip install boto3 pandas numpy python-dotenv
```

**2. Configure credentials**
```bash
cp .env.example .env
# Fill in your AWS credentials in .env
```

```env
AWS_ACCESS_KEY_ID=your_key
AWS_SECRET_ACCESS_KEY=your_secret
AWS_REGION=eu-north-1
S3_BUCKET=talha-pipeline-demo
```

**3. Run**
```bash
python pipeline.py
```

---

## Example Output

```
2024-04-25 10:12:01  INFO      ═══════════════════════════════
2024-04-25 10:12:01  INFO      AWS S3 DATA PIPELINE — Run ID: 20240425_101201
2024-04-25 10:12:01  INFO      STEP 1 — Generating raw dataset
2024-04-25 10:12:01  INFO        Generated 5,000 rows with intentional dirty records
2024-04-25 10:12:02  INFO      STEP 2 — Uploading raw data to S3 (landing zone)
2024-04-25 10:12:02  INFO        ↑ Uploaded  s3://talha-pipeline-demo/raw/orders_...csv
2024-04-25 10:12:03  INFO      STEP 3 — Downloading raw data and transforming
2024-04-25 10:12:03  INFO        Data quality fixes: {negative_prices: 66, zero_qty: 67, bad_dates: 67, imputed: 1,498}
2024-04-25 10:12:03  INFO      STEP 4 — Uploading clean data to S3 (processed zone)
2024-04-25 10:12:04  INFO        ↑ Uploaded  s3://talha-pipeline-demo/processed/orders_clean_...csv
2024-04-25 10:12:05  INFO      STEP 5 — Reading processed data and generating report
2024-04-25 10:12:05  INFO      PIPELINE COMPLETE
```

---

## Security Notes

- Credentials are loaded from `.env` — never hardcoded
- `.env` is in `.gitignore` — never committed
- IAM user has only `AmazonS3FullAccess` — principle of least privilege
- All S3 buckets have public access blocked

---

## What I'd Add Next

- Schedule with AWS Lambda + EventBridge for automated daily runs
- Add SNS notification on pipeline failure
- Extend to read from S3 into a Pandas/SQL analytics layer (connecting to the [campaign analytics project](https://github.com/talhaamin026/campaign-analytics))
- Add Parquet output format for Databricks compatibility

---

## Author

**Talha Amin** — MSc Visual Computing, Otto-von-Guericke University Magdeburg
[linkedin.com/in/talhaamin026](https://linkedin.com/in/talhaamin026) · talhaamin026@gmail.com
