#!/usr/bin/env bash
# Load the SAME synthetic data as the offline warehouse into one BigQuery dataset.
#   python data/make_offline_db.py          # writes data/landing/{customers,sales}/*.csv
#   bash infra/load_bigquery.sh             # dry run: print only
#   EXECUTE=1 bash infra/load_bigquery.sh   # really run (teacher, after review)
# NOT VERIFIED against a real project. stg_sales is a VIEW over an EXTERNAL table on the
# landing prefix, so a sale written by the ingestion agent is visible at once.
set -euo pipefail
cd "$(dirname "$0")/.."
PROJECT="${GOOGLE_CLOUD_PROJECT:-my-teaching-project}"
DATASET="${BQ_DATASET:-student_alice}"
LOCATION="${BQ_LOCATION:-EU}"
BUCKET="${GCS_BUCKET:-my-teaching-bucket}"
PREFIX="${GCS_PREFIX:-student_alice/raw/sales}"
FQ="${PROJECT}.${DATASET}"

run() { if [[ "${EXECUTE:-0}" == "1" ]]; then "$@"; else printf '+'; printf ' %q' "$@"; echo; fi; }
sql() { run bq query --project_id="$PROJECT" --location="$LOCATION" --use_legacy_sql=false "$1"; }

run bq --location="$LOCATION" mk --dataset "${PROJECT}:${DATASET}"
run gcloud storage cp data/landing/sales/sales_base.csv "gs://${BUCKET}/${PREFIX}/sales_base.csv"
run bq load --project_id="$PROJECT" --location="$LOCATION" --source_format=CSV --skip_leading_rows=1 \
    "${DATASET}.raw_customers" data/landing/customers/users.csv \
    "USER_ID:INT64,FIRST_NAME:STRING,LAST_NAME:STRING,COUNTRY:STRING,AGE_RANGE:STRING,SEX:STRING,JOBTYPE:STRING,COMPANY_NAME:STRING"

sql "CREATE OR REPLACE EXTERNAL TABLE \`${FQ}.raw_sales\`
     (USER_ID INT64, PRODUCT_COUNT INT64, PRICE INT64, DATE DATE, IN_STORE BOOL, STORE_COUNTRY STRING)
     OPTIONS (format = 'CSV', skip_leading_rows = 1, uris = ['gs://${BUCKET}/${PREFIX}/*.csv'])"
sql "CREATE OR REPLACE VIEW \`${FQ}.stg_customers\` AS
     SELECT USER_ID AS customer_id, FIRST_NAME AS first_name, LAST_NAME AS last_name,
            COUNTRY AS country, AGE_RANGE AS age_range, SEX AS sex, JOBTYPE AS job_type,
            COMPANY_NAME AS company_name FROM \`${FQ}.raw_customers\`"
sql "CREATE OR REPLACE VIEW \`${FQ}.stg_sales\`
     (customer_id, product_count, price OPTIONS (description = 'Total price of the line in whole euros (unit price x product_count)'),
      sale_date, in_store, store_country OPTIONS (description = 'Country of the store; Not specified for online sales (in_store = false)'))
     AS SELECT USER_ID, PRODUCT_COUNT, PRICE, DATE, IN_STORE, STORE_COUNTRY FROM \`${FQ}.raw_sales\`"
sql "CREATE OR REPLACE VIEW \`${FQ}.dim_customers\` AS
     WITH customer_sales AS (
       SELECT customer_id, MIN(sale_date) AS first_sale_date, MAX(sale_date) AS most_recent_sale_date,
              COUNT(*) AS number_of_sales FROM \`${FQ}.stg_sales\` GROUP BY customer_id)
     SELECT c.customer_id, c.first_name, c.last_name, c.country, s.first_sale_date,
            s.most_recent_sale_date, COALESCE(s.number_of_sales, 0) AS number_of_sales
     FROM \`${FQ}.stg_customers\` c LEFT JOIN customer_sales s USING (customer_id)"
