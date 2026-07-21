#!/usr/bin/env bash
# =============================================================================
# BA Data Mesh Demo - tear everything down.
#   Destroys ALL Confluent Cloud resources created by this demo and removes the
#   generated producer connection config.
#
# Usage:
#   ./destroy.sh          # prompts for confirmation
#   ./destroy.sh --yes    # no prompt
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TF_DIR="$SCRIPT_DIR/terraform"
PROD_DIR="$SCRIPT_DIR/producers"

AUTO=0
[[ "${1:-}" == "--yes" ]] && AUTO=1

log() { printf '\n\033[1;34m==> %s\033[0m\n' "$*"; }
err() { printf '\033[1;31mERROR: %s\033[0m\n' "$*" >&2; }

command -v terraform >/dev/null || { err "terraform not found in PATH"; exit 1; }

# Load .env if present (same resolution as deploy.sh)
if [[ -f "$SCRIPT_DIR/.env" ]]; then
  set -a
  # shellcheck disable=SC1091
  source "$SCRIPT_DIR/.env"
  set +a
fi

# Credentials (env vars or terraform/terraform.tfvars)
if [[ -n "${CONFLUENT_CLOUD_API_KEY:-}" && -n "${CONFLUENT_CLOUD_API_SECRET:-}" ]]; then
  export TF_VAR_confluent_cloud_api_key="$CONFLUENT_CLOUD_API_KEY"
  export TF_VAR_confluent_cloud_api_secret="$CONFLUENT_CLOUD_API_SECRET"
elif [[ ! -f "$TF_DIR/terraform.tfvars" ]]; then
  err "No credentials found (env vars or terraform/terraform.tfvars)."
  exit 1
fi

if [[ "$AUTO" != "1" ]]; then
  read -r -p "This will DESTROY all BA Data Mesh resources in Confluent Cloud. Continue? [y/N] " ans
  [[ "$ans" == "y" || "$ans" == "Y" ]] || { echo "Aborted."; exit 0; }
fi

cd "$TF_DIR"
log "terraform destroy"

# Stream Catalog is eventually consistent: deleting tag bindings and then
# immediately deleting the tag definitions can 409 ("still in use") until the
# binding removals are indexed. Retry to let the catalog catch up.
DESTROY_RETRIES=3
attempt=1
until terraform destroy -auto-approve -input=false; do
  if [[ $attempt -ge $DESTROY_RETRIES ]]; then
    err "terraform destroy failed after $DESTROY_RETRIES attempts"
    exit 1
  fi
  log "destroy attempt $attempt failed (often catalog indexing lag on tag deletions). Retrying in 30s..."
  attempt=$((attempt + 1))
  sleep 30
done

log "Cleaning up generated files"
rm -f "$PROD_DIR/connection.json"

log "Teardown complete."
