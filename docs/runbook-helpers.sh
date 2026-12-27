# Helpers for docs/runbook-real-account.md. Source at the start of each block:
#   . "$HOME/Documents/Brand-Portfolio/item1/streaming-lakehouse-reference/docs/runbook-helpers.sh"
# Works in zsh (the macOS default) and bash. Safe to source again.

TRIAL_HOME="$HOME/.lakehouse-trial"   # settings and secrets, outside any synced folder
mkdir -p "$TRIAL_HOME" && chmod 700 "$TRIAL_HOME"
touch "$TRIAL_HOME/settings.env" "$TRIAL_HOME/secrets.env" && chmod 600 "$TRIAL_HOME/secrets.env"
. "$TRIAL_HOME/settings.env"
. "$TRIAL_HOME/secrets.env"

BP="$HOME/Documents/Brand-Portfolio"
ITEM="$BP/item1"
REF="$ITEM/streaming-lakehouse-reference"
GW="$ITEM/lakehouse-agent-gateway"
KEYS="$TRIAL_HOME/keys"
mkdir -p "$KEYS" && chmod 700 "$KEYS"
export TRIAL_HOME BP ITEM REF GW KEYS
mkdir -p "$BP/test-logs"
# One log per run; the date is fixed on first use so later stages append to the same file.
if [ -z "${LOG:-}" ]; then
  LOG="$BP/test-logs/item1-real-account-$(date +%F).log"
  echo "export LOG=\"$LOG\"" >> "$TRIAL_HOME/settings.env"
fi
export LOG

# setting NAME VALUE: remember a non-secret value for later blocks (account IDs stay on this Mac).
setting() {
  grep -v "^export $1=" "$TRIAL_HOME/settings.env" > "$TRIAL_HOME/settings.tmp" || true
  printf 'export %s="%s"\n' "$1" "$2" >> "$TRIAL_HOME/settings.tmp"
  mv "$TRIAL_HOME/settings.tmp" "$TRIAL_HOME/settings.env"
  export "$1=$2"
}

# secret NAME VALUE: the same, in a file only you can read. Never written to the log.
secret() {
  grep -v "^export $1=" "$TRIAL_HOME/secrets.env" > "$TRIAL_HOME/secrets.tmp" || true
  printf "export %s='%s'\n" "$1" "$2" >> "$TRIAL_HOME/secrets.tmp"
  mv "$TRIAL_HOME/secrets.tmp" "$TRIAL_HOME/secrets.env" && chmod 600 "$TRIAL_HOME/secrets.env"
  export "$1=$2"
}

# t NAME COMMAND [ARGS...]: run a command, show its output, append it to the log with PASS or FAIL.
t() {
  _t_name="$1"; shift
  printf '\n=== %s  %s\n$ %s\n' "$(date '+%F %T')" "$_t_name" "$*" >> "$LOG"
  _t_rc_file="$(mktemp)"
  { "$@"; echo $? > "$_t_rc_file"; } 2>&1 | tee -a "$LOG"
  _t_rc="$(cat "$_t_rc_file")"; rm -f "$_t_rc_file"
  if [ "$_t_rc" = 0 ]; then
    echo "PASS  $_t_name" | tee -a "$LOG"
  else
    echo "FAIL  $_t_name (exit $_t_rc)" | tee -a "$LOG"
  fi
  return 0
}

# snowc ...: Snowflake CLI with this run's own config file, so other Snowflake connections are untouched.
snowc() { snow --config-file "$TRIAL_HOME/snow-config.toml" "$@"; }

# tfmanaged ...: Terraform in the trial-managed environment (Confluent-managed storage, no AWS).
tfmanaged() { terraform -chdir="$REF/terraform/environments/trial-managed" "$@"; }

# tfdev ...: Terraform in the dev environment folder.
tfdev() { terraform -chdir="$REF/terraform/environments/dev" "$@"; }

# aws_env: put the signed-in AWS session into environment variables for Terraform (not logged).
aws_env() { eval "$(aws configure export-credentials --profile lakehouse-trial --format env)"; export AWS_REGION=eu-west-2; }

# note TEXT: add a line to the log.
note() { printf '\n--- %s  %s\n' "$(date '+%F %T')" "$*" | tee -a "$LOG"; }
