#!/usr/bin/env bash
# Creates the Google Cloud resources and installs the Flink Kubernetes Operator.
source "$(dirname "$0")/lib.sh"
G=(--project "$PROJECT_ID" --quiet)
# If a step fails, let the background steps finish, so that cleanup.sh can delete what they create.
finish() {
  local status=$?
  wait
  [ "$status" -eq 0 ] || echo "Setup failed. Fix the cause, run ./cleanup.sh, then try again." >&2
}
trap finish EXIT

gcloud services enable container.googleapis.com artifactregistry.googleapis.com \
  pubsub.googleapis.com bigquery.googleapis.com storage.googleapis.com iam.googleapis.com "${G[@]}"

# The cluster takes several minutes, so create it while the rest is prepared.
gcloud container clusters create-auto "$NAME" --region "$REGION" "${G[@]}" &
cluster=$!

image() {
  gcloud artifacts repositories create "$NAME" --repository-format docker --location "$REGION" "${G[@]}"
  # Autopilot nodes pull the image as the project's default compute service account.
  local number
  number=$(gcloud projects describe "$PROJECT_ID" --format 'value(projectNumber)')
  gcloud artifacts repositories add-iam-policy-binding "$NAME" --location "$REGION" "${G[@]}" \
    --member "serviceAccount:${number}-compute@developer.gserviceaccount.com" \
    --role roles/artifactregistry.reader >/dev/null
  docker build --platform linux/amd64 --build-arg "CONNECTOR_VERSION=$CONNECTOR_VERSION" -t "$IMAGE" .
  gcloud auth print-access-token |
    docker login -u oauth2accesstoken --password-stdin "https://${REGION}-docker.pkg.dev"
  docker push --quiet "$IMAGE"
}
image &
image=$!

gcloud iam service-accounts create "$NAME" "${G[@]}"
gcloud pubsub topics create "$NAME" "${G[@]}"
gcloud pubsub subscriptions create "$NAME" --topic "$NAME" --ack-deadline 60 "${G[@]}"
gcloud storage buckets create "gs://$BUCKET" --location "$REGION" \
  --uniform-bucket-level-access --soft-delete-duration 0 "${G[@]}"
gcloud storage buckets update "gs://$BUCKET" --lifecycle-file lifecycle.json "${G[@]}"
# Tables in the dataset expire after one day.
bq --project_id "$PROJECT_ID" --location "$REGION" mk --dataset --default_table_expiration 86400 "$DATASET"
render sql/create-table.sql | bq --project_id "$PROJECT_ID" --location "$REGION" query --use_legacy_sql=false

# A new service account takes a moment to become visible to every service.
retry() { for _ in 1 2 3 4 5 6 7 8; do "$@" >/dev/null && return; sleep 10; done; return 1; }
M=(--member "serviceAccount:$SERVICE_ACCOUNT")
retry gcloud pubsub topics add-iam-policy-binding "$NAME" "${M[@]}" --role roles/pubsub.publisher "${G[@]}"
retry gcloud pubsub subscriptions add-iam-policy-binding "$NAME" "${M[@]}" --role roles/pubsub.subscriber "${G[@]}"
retry gcloud pubsub subscriptions add-iam-policy-binding "$NAME" "${M[@]}" --role roles/pubsub.viewer "${G[@]}"
retry gcloud storage buckets add-iam-policy-binding "gs://$BUCKET" "${M[@]}" --role roles/storage.objectUser "${G[@]}"
retry gcloud projects add-iam-policy-binding "$PROJECT_ID" "${M[@]}" --role roles/bigquery.jobUser --condition None --quiet
retry bq --project_id "$PROJECT_ID" --location "$REGION" query --use_legacy_sql=false \
  "GRANT \`roles/bigquery.dataEditor\` ON SCHEMA \`$PROJECT_ID.$DATASET\` TO 'serviceAccount:$SERVICE_ACCOUNT'"

wait "$cluster"
wait "$image"
gcloud container clusters get-credentials "$NAME" --region "$REGION" "${G[@]}"
# Lets the Kubernetes service account "flink" in this namespace act as the Google one, without a key.
retry gcloud iam service-accounts add-iam-policy-binding "$SERVICE_ACCOUNT" "${G[@]}" \
  --member "serviceAccount:${PROJECT_ID}.svc.id.goog[${NAME}/flink]" --role roles/iam.workloadIdentityUser

kubectl create namespace "$NAME"
helm install flink-kubernetes-operator \
  "https://downloads.apache.org/flink/flink-kubernetes-operator-${OPERATOR_VERSION}/flink-kubernetes-operator-${OPERATOR_VERSION}-helm.tgz" \
  --set webhook.create=false --set "watchNamespaces={$NAME}" --wait --timeout 10m
kubectl annotate serviceaccount flink -n "$NAME" "iam.gke.io/gcp-service-account=$SERVICE_ACCOUNT"
echo "Ready. Next: ./deploy.sh pipeline, then ./deploy.sh generator"
