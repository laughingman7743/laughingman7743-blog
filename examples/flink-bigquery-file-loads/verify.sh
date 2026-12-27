#!/usr/bin/env bash
# Checks that every event the generator publishes has reached BigQuery. Fails while some are missing.
source "$(dirname "$0")/lib.sh"
kubectl get flinkdeployments -n "$NAME"
result=$(bq --project_id "$PROJECT_ID" --location "$REGION" --format csv --quiet query --use_legacy_sql=false \
  "SELECT COUNT(*), COUNT(DISTINCT event_id) FROM \`$PROJECT_ID.$DATASET.events\`" | tail -n 1)
if ! [[ $result =~ ^[0-9]+,[0-9]+$ ]]; then
  echo "Unexpected query result: $result" >&2
  exit 1
fi
rows=${result%,*}
distinct=${result#*,}
echo "expected events: $MESSAGES"
echo "distinct events: $distinct"
echo "rows:            $rows"
if [ "$distinct" -lt "$MESSAGES" ]; then
  echo "Some events are missing. If the generator has finished, try again after the next checkpoint." >&2
  exit 1
fi
echo "All events arrived."
