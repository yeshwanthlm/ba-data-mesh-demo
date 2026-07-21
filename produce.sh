#!/usr/bin/env bash
# =============================================================================
# BA Data Mesh Demo - produce sample data into the source topics.
#   Refreshes the producer connection config from Terraform outputs, sets up the
#   Python venv, then publishes correlated BA job-seeker events. Flink turns those
#   into the statistik.arbeitssuchende.person360 product downstream.
#
# Usage:
#   ./produce.sh          # produce continuously until Ctrl-C
#   ./produce.sh 500      # produce exactly 500 job seekers, then stop
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TF_DIR="$SCRIPT_DIR/terraform"
PROD_DIR="$SCRIPT_DIR/producers"

log() { printf '\n\033[1;34m==> %s\033[0m\n' "$*"; }
err() { printf '\033[1;31mERROR: %s\033[0m\n' "$*" >&2; }

command -v terraform >/dev/null || { err "terraform not found in PATH"; exit 1; }
command -v python3   >/dev/null || { err "python3 not found in PATH"; exit 1; }

COUNT="${1:-}"
if [[ -n "$COUNT" && ! "$COUNT" =~ ^[0-9]+$ ]]; then
  err "Argument must be a positive integer (number of job seekers). Got: $COUNT"
  exit 1
fi

# Load .env so terraform output can authenticate if needed.
if [[ -f "$SCRIPT_DIR/.env" ]]; then
  set -a
  # shellcheck disable=SC1091
  source "$SCRIPT_DIR/.env"
  set +a
  export TF_VAR_confluent_cloud_api_key="${CONFLUENT_CLOUD_API_KEY:-}"
  export TF_VAR_confluent_cloud_api_secret="${CONFLUENT_CLOUD_API_SECRET:-}"
fi

# --- Refresh producer connection config from Terraform outputs ---
log "Exporting producer connection config from Terraform outputs"
( cd "$TF_DIR" && terraform output -json producer_connection ) > "$PROD_DIR/connection.json"

# --- Python venv + deps ---
cd "$PROD_DIR"
if [[ ! -d .venv ]]; then
  log "Creating Python virtualenv"
  python3 -m venv .venv
fi
# shellcheck disable=SC1091
source .venv/bin/activate
log "Installing Python dependencies"
pip install --quiet --upgrade pip
pip install --quiet -r requirements.txt

if [[ -n "$COUNT" ]]; then
  log "Producing sample data for $COUNT job seekers"
  python produce.py --count "$COUNT" --config connection.json
else
  log "Producing continuously (Ctrl-C to stop)"
  python produce.py --continuous --count 20 --config connection.json
fi
deactivate
