# shellcheck shell=bash disable=SC2034
# Shared by the other scripts: settings, and template rendering.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
set -a
# shellcheck source=config.env
source "${CONFIG:-config.env}"
IMAGE=${REGION}-docker.pkg.dev/${PROJECT_ID}/${NAME}/flink:${CONNECTOR_VERSION}
SERVICE_ACCOUNT=${NAME}@${PROJECT_ID}.iam.gserviceaccount.com
# A new value makes the operator restart the job, so deploying again is an upgrade.
RESTART_NONCE=$(date +%s)
set +a

if [ "$PROJECT_ID" = my-project ]; then
  echo "Set PROJECT_ID in config.env first." >&2
  exit 1
fi

# Uses a kubeconfig of its own, so your current kubectl context stays as it is.
export KUBECONFIG=$PWD/kubeconfig

render() {
  # shellcheck disable=SC2016
  envsubst '$PROJECT_ID $NAME $BUCKET $DATASET $IMAGE $RESTART_NONCE $MESSAGES_PER_SECOND $MESSAGES $MAX_OUTSTANDING_MESSAGES $MAX_OUTSTANDING_BYTES' <"$1"
}
