#!/usr/bin/env bash
# Deploys k8s/<job>.yaml with sql/<job>.sql, where <job> is "pipeline" or "generator".
# Running it again restarts the job; the pipeline normally resumes from a new savepoint.
source "$(dirname "$0")/lib.sh"
job=${1:?usage: ./deploy.sh pipeline|generator}
# Render both before changing anything, so that a failure leaves the running job alone.
sql=$(render "sql/$job.sql")
manifest=$(render "k8s/$job.yaml")
kubectl create configmap "$job-sql" -n "$NAME" --from-literal "$job.sql=$sql" --dry-run=client -o yaml |
  kubectl apply -f -
kubectl apply -n "$NAME" -f - <<<"$manifest"
