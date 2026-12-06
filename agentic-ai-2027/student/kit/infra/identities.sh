#!/usr/bin/env bash
# One identity per agent (teacher, once per student dataset). PRINTS the commands by default.
#   bash infra/identities.sh                 # dry run: print only (this is all the AI ever ran)
#   EXECUTE=1 bash infra/identities.sh       # really run them (teacher, after review)
# NOT VERIFIED against a real project. No key file is ever created: agents run with
# the student's own login (ADC) IMPERSONATING the agent's service account.
set -euo pipefail
PROJECT="${GOOGLE_CLOUD_PROJECT:-my-teaching-project}"
DATASET="${BQ_DATASET:-student_alice}"          # one dataset per student
BUCKET="${GCS_BUCKET:-my-teaching-bucket}"
PREFIX="${GCS_PREFIX:-student_alice/raw/sales}"  # the only place the ingestion agent may write
STUDENT="${STUDENT_EMAIL:-student@example.com}"
SUFFIX="${SA_SUFFIX:-alice}"                     # SA ids: 6-30 chars, lowercase, digits, dashes
BQ_SA="agent-bq-${SUFFIX}@${PROJECT}.iam.gserviceaccount.com"
ING_SA="agent-ingest-${SUFFIX}@${PROJECT}.iam.gserviceaccount.com"

run() { if [[ "${EXECUTE:-0}" == "1" ]]; then "$@"; else printf '+'; printf ' %q' "$@"; echo; fi; }

# 1. data agent: read ONE dataset, run jobs, nothing else
run gcloud iam service-accounts create "agent-bq-${SUFFIX}" --project="$PROJECT" \
    --display-name="Agentic lab: BigQuery reader (${SUFFIX})"
run gcloud projects add-iam-policy-binding "$PROJECT" \
    --member="serviceAccount:${BQ_SA}" --role="roles/bigquery.jobUser" --condition=None
run bq query --project_id="$PROJECT" --use_legacy_sql=false \
    "GRANT \`roles/bigquery.dataViewer\` ON SCHEMA \`${PROJECT}.${DATASET}\` TO \"serviceAccount:${BQ_SA}\""
#   the external table over gs://BUCKET/PREFIX also needs read access to the objects:
run gcloud storage buckets add-iam-policy-binding "gs://${BUCKET}" \
    --member="serviceAccount:${BQ_SA}" --role="roles/storage.objectViewer" \
    --condition="expression=resource.name.startsWith(\"projects/_/buckets/${BUCKET}/objects/${PREFIX}/\"),title=read-own-prefix"

# 2. ingestion agent: CREATE objects under one prefix (no read, no delete, no overwrite)
run gcloud iam service-accounts create "agent-ingest-${SUFFIX}" --project="$PROJECT" \
    --display-name="Agentic lab: sales ingestion (${SUFFIX})"
run gcloud storage buckets add-iam-policy-binding "gs://${BUCKET}" \
    --member="serviceAccount:${ING_SA}" --role="roles/storage.objectCreator" \
    --condition="expression=resource.name.startsWith(\"projects/_/buckets/${BUCKET}/objects/${PREFIX}/\"),title=write-own-prefix"

# 3. the student may impersonate ONLY their two agents (short-lived tokens, no keys)
for SA in "$BQ_SA" "$ING_SA"; do
  run gcloud iam service-accounts add-iam-policy-binding "$SA" --project="$PROJECT" \
      --member="user:${STUDENT}" --role="roles/iam.serviceAccountTokenCreator"
done

# 4. the model calls (Vertex AI) use the student's own login: roles/aiplatform.user on the project
run gcloud projects add-iam-policy-binding "$PROJECT" \
    --member="user:${STUDENT}" --role="roles/aiplatform.user" --condition=None

echo "# then in .env: BQ_AGENT_SERVICE_ACCOUNT=${BQ_SA}  INGESTION_AGENT_SERVICE_ACCOUNT=${ING_SA}"
