#!/usr/bin/env bash
# =============================================================================
# BA Data Mesh Demo - deploy all infrastructure
#   terraform init + apply (Confluent Cloud infra, RBAC, schemas, Flink compute
#   pool + statements, Stream Catalog tags + business metadata) and export the
#   producer connection config.
#
#   This script provisions infrastructure only. To publish sample data, run
#   ./produce.sh afterwards.
#
# Credentials (Confluent Cloud Resource Management API key/secret) are read from
#   - a .env file at the repo root (see .env.example), or
#   - env vars CONFLUENT_CLOUD_API_KEY / CONFLUENT_CLOUD_API_SECRET, or
#   - terraform/terraform.tfvars
#
# Usage:
#   ./deploy.sh                 # deploy / update all infrastructure
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TF_DIR="$SCRIPT_DIR/terraform"
PROD_DIR="$SCRIPT_DIR/producers"

APPLY_RETRIES=3

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help) grep '^#' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "Unknown option: $1" >&2; exit 1 ;;
  esac
done

log() { printf '\n\033[1;34m==> %s\033[0m\n' "$*"; }
err() { printf '\033[1;31mERROR: %s\033[0m\n' "$*" >&2; }

command -v terraform >/dev/null || { err "terraform not found in PATH"; exit 1; }
command -v python3   >/dev/null || { err "python3 not found in PATH"; exit 1; }

# --- Load .env if present (does not override already-exported vars) --------
if [[ -f "$SCRIPT_DIR/.env" ]]; then
  set -a
  # shellcheck disable=SC1091
  source "$SCRIPT_DIR/.env"
  set +a
fi

# --- Credentials ---------------------------------------------------------
if [[ -n "${CONFLUENT_CLOUD_API_KEY:-}" && -n "${CONFLUENT_CLOUD_API_SECRET:-}" ]]; then
  export TF_VAR_confluent_cloud_api_key="$CONFLUENT_CLOUD_API_KEY"
  export TF_VAR_confluent_cloud_api_secret="$CONFLUENT_CLOUD_API_SECRET"
  log "Using Confluent Cloud credentials from environment variables"
elif [[ -f "$TF_DIR/terraform.tfvars" ]]; then
  log "Using Confluent Cloud credentials from terraform/terraform.tfvars"
else
  err "No credentials found. Create a .env file at the repo root (see .env.example),"
  err "or export CONFLUENT_CLOUD_API_KEY and CONFLUENT_CLOUD_API_SECRET,"
  err "or create terraform/terraform.tfvars (see terraform/terraform.tfvars.example)."
  exit 1
fi

# --- Terraform apply (with retries for eventual catalog consistency) ------
cd "$TF_DIR"
log "terraform init"
terraform init -input=false

attempt=1
until terraform apply -auto-approve -input=false; do
  if [[ $attempt -ge $APPLY_RETRIES ]]; then
    err "terraform apply failed after $APPLY_RETRIES attempts"
    exit 1
  fi
  log "apply attempt $attempt failed (often catalog indexing lag on tag/metadata bindings). Retrying in 30s..."
  attempt=$((attempt + 1))
  sleep 30
done
log "Infrastructure deployed"

# --- Export producer connection config -----------------------------------
log "Exporting producer connection config"
terraform output -json producer_connection > "$PROD_DIR/connection.json"

log "Deploy complete."
echo
echo "Next steps:"
echo "  - Produce sample data:  ./produce.sh 200   (or ./produce.sh for continuous)"
echo "  - Confluent Cloud Console -> Environment 'ba-data-mesh' -> Data Portal to browse products, tags, metadata"
echo "  - Flink -> Statements to watch the person360 pipeline"
echo "  - Topic statistik.arbeitssuchende.person360 holds the Arbeitssuchender 360 product"
