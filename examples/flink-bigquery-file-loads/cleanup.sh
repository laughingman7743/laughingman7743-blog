#!/usr/bin/env bash
# Deletes the resources named by config.env with everything in them, whether or not setup.sh
# created them. Continues past anything already gone.
source "$(dirname "$0")/lib.sh"
cat <<EOF
This deletes the following from project $PROJECT_ID, with everything in them:
  GKE cluster, Pub/Sub topic and subscription, Artifact Registry repository: $NAME ($REGION)
  Service account:  $SERVICE_ACCOUNT
  BigQuery dataset: $DATASET
  Bucket:           gs://$BUCKET
and the local file $KUBECONFIG
EOF
read -r -p "Type the project ID to continue: " answer
[ "$answer" = "$PROJECT_ID" ] || { echo "Nothing deleted."; exit 1; }
set +e
G=(--project "$PROJECT_ID" --quiet)
failed=()
pids=()
labels=()
start() { labels+=("$1"); shift; "$@" & pids+=($!); }

gcloud projects remove-iam-policy-binding "$PROJECT_ID" --member "serviceAccount:$SERVICE_ACCOUNT" \
  --role roles/bigquery.jobUser --condition None --quiet >/dev/null || failed+=("project role binding")
start "service account" gcloud iam service-accounts delete "$SERVICE_ACCOUNT" "${G[@]}"
start "GKE cluster" gcloud container clusters delete "$NAME" --region "$REGION" "${G[@]}"
start "subscription" gcloud pubsub subscriptions delete "$NAME" "${G[@]}"
start "topic" gcloud pubsub topics delete "$NAME" "${G[@]}"
start "image repository" gcloud artifacts repositories delete "$NAME" --location "$REGION" "${G[@]}"
start "dataset" bq --project_id "$PROJECT_ID" rm -r -f --dataset "$DATASET"
for i in "${!pids[@]}"; do
  wait "${pids[$i]}" || failed+=("${labels[$i]}")
done
# After the cluster, so that the job cannot write to the bucket while it is being deleted.
# Bucket names are global, so make sure this one belongs to the project.
if gcloud storage ls "${G[@]}" | grep -xF "gs://$BUCKET/" >/dev/null; then
  gcloud storage rm --recursive "gs://$BUCKET" "${G[@]}" || failed+=("bucket")
else
  failed+=("bucket (not found in $PROJECT_ID)")
fi
rm -f "$KUBECONFIG" || failed+=("$KUBECONFIG")

if [ "${#failed[@]}" -gt 0 ]; then
  echo "Not deleted, or already gone. Check these, because they may still cost money:" >&2
  printf '  %s\n' "${failed[@]}" >&2
  exit 1
fi
echo "Everything is deleted."
