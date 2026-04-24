"""
AWS S3 Data Pipeline
=====================
A lightweight ETL pipeline that:
  1. Generates a raw e-commerce dataset locally
  2. Uploads raw data to S3 (landing zone)
  3. Downloads, transforms, and cleans the data
  4. Uploads the processed data back to S3 (processed zone)
  5. Reads the processed file back from S3 and runs a summary report
  6. Logs every step with timestamps

Stack  : Python, boto3, pandas, AWS S3
Author : Talha Amin
"""

import boto3
import pandas as pd
import numpy as np
import os
import json
import logging
from io import StringIO, BytesIO
from datetime import datetime, timedelta
from dotenv import load_dotenv

load_dotenv()

# ── Logging ────────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler("outputs/pipeline.log"),
    ]
)
log = logging.getLogger(__name__)

# ── Config ─────────────────────────────────────────────────────────────────────
AWS_ACCESS_KEY_ID     = os.getenv("AWS_ACCESS_KEY_ID")
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY")
AWS_REGION            = os.getenv("AWS_REGION", "eu-north-1")
S3_BUCKET             = os.getenv("S3_BUCKET", "talha-pipeline-demo")

RUN_ID        = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
RAW_KEY       = f"raw/orders_{RUN_ID}.csv"
PROCESSED_KEY = f"processed/orders_clean_{RUN_ID}.csv"
REPORT_KEY    = f"reports/summary_{RUN_ID}.json"

os.makedirs("outputs", exist_ok=True)
os.makedirs("data",    exist_ok=True)

# ══════════════════════════════════════════════════════════════════════════════
# HELPERS
# ══════════════════════════════════════════════════════════════════════════════

def get_s3_client():
    return boto3.client(
        "s3",
        region_name=AWS_REGION,
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
    )

def upload_df_to_s3(s3, df, key):
    """Upload a DataFrame as CSV directly to S3 — no local file needed."""
    buf = StringIO()
    df.to_csv(buf, index=False)
    s3.put_object(
        Bucket=S3_BUCKET,
        Key=key,
        Body=buf.getvalue().encode("utf-8"),
        ContentType="text/csv",
    )
    log.info(f"  ↑ Uploaded  s3://{S3_BUCKET}/{key}  ({len(df):,} rows)")

def download_df_from_s3(s3, key):
    """Download a CSV from S3 and return as DataFrame."""
    obj = s3.get_object(Bucket=S3_BUCKET, Key=key)
    df  = pd.read_csv(BytesIO(obj["Body"].read()))
    log.info(f"  ↓ Downloaded  s3://{S3_BUCKET}/{key}  ({len(df):,} rows)")
    return df

def upload_json_to_s3(s3, data, key):
    s3.put_object(
        Bucket=S3_BUCKET,
        Key=key,
        Body=json.dumps(data, indent=2).encode("utf-8"),
        ContentType="application/json",
    )
    log.info(f"  ↑ Uploaded report  s3://{S3_BUCKET}/{key}")

def list_s3_prefix(s3, prefix):
    resp = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=prefix)
    return [o["Key"] for o in resp.get("Contents", [])]

# ══════════════════════════════════════════════════════════════════════════════
# STEP 1 — GENERATE RAW DATA
# ══════════════════════════════════════════════════════════════════════════════
def generate_raw_data(n=5_000):
    log.info("STEP 1 — Generating raw dataset")
    np.random.seed(42)

    categories = ["Electronics","Clothing","Health & Beauty",
                  "Sports","Home & Garden","Books","Toys","Food"]
    statuses   = ["delivered","delivered","delivered","shipped","cancelled","refunded"]
    countries  = ["DE","AT","CH","NL","FR"]

    start = datetime(2023, 1, 1)
    data  = {
        "order_id":    range(1, n + 1),
        "customer_id": np.random.randint(1, 3001, n),
        "order_date":  [(start + timedelta(days=int(d))).strftime("%Y-%m-%d")
                        for d in np.random.randint(0, 540, n)],
        "category":    np.random.choice(categories, n),
        "price_eur":   np.round(np.random.uniform(5, 500, n), 2),
        "quantity":    np.random.randint(1, 5, n),
        "status":      np.random.choice(statuses, n),
        "country":     np.random.choice(countries, n, p=[0.50,0.15,0.15,0.10,0.10]),
        "delivery_days": np.where(
            np.random.choice(statuses, n) == "delivered",
            np.random.randint(1, 21, n),
            np.nan
        ),
        "review_score": np.where(
            np.random.random(n) > 0.3,
            np.random.choice([1,2,3,4,5], n, p=[0.04,0.07,0.14,0.35,0.40]),
            np.nan   # intentional missing values for cleaning step
        ),
    }

    df = pd.DataFrame(data)

    # Inject realistic dirty data
    dirty_idx = np.random.choice(df.index, size=int(n * 0.04), replace=False)
    df.loc[dirty_idx[:len(dirty_idx)//3], "price_eur"]    = -99.99   # negative prices
    df.loc[dirty_idx[len(dirty_idx)//3:2*len(dirty_idx)//3], "quantity"] = 0  # zero qty
    df.loc[dirty_idx[2*len(dirty_idx)//3:], "order_date"] = "9999-99-99"  # bad dates

    log.info(f"  Generated {len(df):,} rows with intentional dirty records")
    return df

# ══════════════════════════════════════════════════════════════════════════════
# STEP 2 — UPLOAD RAW TO S3
# ══════════════════════════════════════════════════════════════════════════════
def upload_raw(s3, df):
    log.info("STEP 2 — Uploading raw data to S3 (landing zone)")
    upload_df_to_s3(s3, df, RAW_KEY)

# ══════════════════════════════════════════════════════════════════════════════
# STEP 3 — TRANSFORM & CLEAN
# ══════════════════════════════════════════════════════════════════════════════
def transform(s3):
    log.info("STEP 3 — Downloading raw data and transforming")
    df = download_df_from_s3(s3, RAW_KEY)

    issues = {}

    # Fix: remove negative prices
    neg = df["price_eur"] < 0
    issues["negative_prices_removed"] = int(neg.sum())
    df = df[~neg]

    # Fix: remove zero quantity
    zero_qty = df["quantity"] == 0
    issues["zero_quantity_removed"] = int(zero_qty.sum())
    df = df[~zero_qty]

    # Fix: drop unparseable dates
    df["order_date"] = pd.to_datetime(df["order_date"], errors="coerce")
    bad_dates = df["order_date"].isna()
    issues["bad_dates_removed"] = int(bad_dates.sum())
    df = df[~bad_dates]

    # Enrich: add total value column
    df["total_value_eur"] = (df["price_eur"] * df["quantity"]).round(2)

    # Enrich: extract month and year
    df["order_month"] = df["order_date"].dt.to_period("M").astype(str)
    df["order_year"]  = df["order_date"].dt.year

    # Standardise: fill missing review scores with median
    median_score = df["review_score"].median()
    missing_reviews = df["review_score"].isna().sum()
    df["review_score"] = df["review_score"].fillna(median_score)
    issues["review_scores_imputed"] = int(missing_reviews)

    # Standardise: title-case category
    df["category"] = df["category"].str.strip().str.title()

    log.info(f"  Data quality fixes applied: {issues}")
    log.info(f"  Clean dataset: {len(df):,} rows remaining")
    return df, issues

# ══════════════════════════════════════════════════════════════════════════════
# STEP 4 — UPLOAD PROCESSED TO S3
# ══════════════════════════════════════════════════════════════════════════════
def upload_processed(s3, df):
    log.info("STEP 4 — Uploading clean data to S3 (processed zone)")
    upload_df_to_s3(s3, df, PROCESSED_KEY)

# ══════════════════════════════════════════════════════════════════════════════
# STEP 5 — READ BACK & REPORT
# ══════════════════════════════════════════════════════════════════════════════
def report(s3, issues):
    log.info("STEP 5 — Reading processed data from S3 and generating report")
    df = download_df_from_s3(s3, PROCESSED_KEY)

    delivered = df[df["status"] == "delivered"]

    summary = {
        "run_id":           RUN_ID,
        "pipeline_run_utc": datetime.utcnow().isoformat(),
        "s3_bucket":        S3_BUCKET,
        "raw_key":          RAW_KEY,
        "processed_key":    PROCESSED_KEY,
        "data_quality": {
            "raw_rows":         df.shape[0] + sum(issues.values()),
            "clean_rows":       df.shape[0],
            **issues,
        },
        "business_summary": {
            "total_orders":       len(df),
            "unique_customers":   int(df["customer_id"].nunique()),
            "total_revenue_eur":  round(float(delivered["total_value_eur"].sum()), 2),
            "avg_order_value":    round(float(df["total_value_eur"].mean()), 2),
            "avg_review_score":   round(float(df["review_score"].mean()), 2),
            "top_category":       df.groupby("category")["total_value_eur"].sum().idxmax(),
            "top_country":        df.groupby("country")["total_value_eur"].sum().idxmax(),
            "delivered_pct":      round(100 * (df["status"]=="delivered").mean(), 1),
        },
        "s3_objects": {
            "raw/":       list_s3_prefix(s3, "raw/"),
            "processed/": list_s3_prefix(s3, "processed/"),
            "reports/":   list_s3_prefix(s3, "reports/"),
        }
    }

    # Save locally
    with open("outputs/summary.json", "w") as f:
        json.dump(summary, f, indent=2)

    # Upload report to S3
    upload_json_to_s3(s3, summary, REPORT_KEY)

    return summary

# ══════════════════════════════════════════════════════════════════════════════
# MAIN
# ══════════════════════════════════════════════════════════════════════════════
def main():
    log.info("=" * 55)
    log.info("  AWS S3 DATA PIPELINE  —  Run ID: " + RUN_ID)
    log.info("=" * 55)

    s3 = get_s3_client()

    # Verify bucket access
    try:
        s3.head_bucket(Bucket=S3_BUCKET)
        log.info(f"  Connected to s3://{S3_BUCKET}  [{AWS_REGION}]")
    except Exception as e:
        log.error(f"Cannot access bucket: {e}")
        raise

    raw_df              = generate_raw_data(n=5_000)
    upload_raw(s3, raw_df)
    clean_df, issues    = transform(s3)
    upload_processed(s3, clean_df)
    summary             = report(s3, issues)

    log.info("=" * 55)
    log.info("  PIPELINE COMPLETE")
    log.info(f"  Clean rows      : {summary['data_quality']['clean_rows']:,}")
    log.info(f"  Total revenue   : €{summary['business_summary']['total_revenue_eur']:,.2f}")
    log.info(f"  Top category    : {summary['business_summary']['top_category']}")
    log.info(f"  Top country     : {summary['business_summary']['top_country']}")
    log.info(f"  Report saved to : outputs/summary.json")
    log.info(f"                  : s3://{S3_BUCKET}/{REPORT_KEY}")
    log.info("=" * 55)

if __name__ == "__main__":
    main()
