# Helpers for docs/runbook-real-account-azure.md. Each stage sources this file first:
#   . "$HOME/Documents/Brand-Portfolio/item2/streaming-lakehouse-reference/docs/runbook-helpers-azure.sh"
# Works in zsh (the macOS default) and bash. Safe to source again.

TRIAL_HOME="$HOME/.lakehouse-trial-azure"   # settings for this run, outside any synced folder
mkdir -p "$TRIAL_HOME" && chmod 700 "$TRIAL_HOME"
touch "$TRIAL_HOME/settings.env"
. "$TRIAL_HOME/settings.env"

BP="$HOME/Documents/Brand-Portfolio"
ITEM="$BP/item2"
REF="$ITEM/streaming-lakehouse-reference"
# The Azure CLI keeps this run's sign-in in its own folder, so any other Azure sign-in on this Mac is untouched.
# Terraform, dbt and the Python scripts all use the CLI's sign-in, so they follow this setting too.
AZURE_CONFIG_DIR="$TRIAL_HOME/azure-cli"
mkdir -p "$AZURE_CONFIG_DIR"
export TRIAL_HOME BP ITEM REF AZURE_CONFIG_DIR
mkdir -p "$BP/test-logs"
# One log per run; the date is fixed on first use so later stages append to the same file.
if [ -z "${LOG:-}" ]; then
  LOG="$BP/test-logs/item2-azure-account-$(date +%F).log"
  echo "export LOG=\"$LOG\"" >> "$TRIAL_HOME/settings.env"
fi
export LOG

# setting NAME VALUE: remember a non-secret value for later stages (names stay on this Mac).
setting() {
  grep -v "^export $1=" "$TRIAL_HOME/settings.env" > "$TRIAL_HOME/settings.tmp" || true
  printf 'export %s="%s"\n' "$1" "$2" >> "$TRIAL_HOME/settings.tmp"
  mv "$TRIAL_HOME/settings.tmp" "$TRIAL_HOME/settings.env"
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

# tfaz ...: Terraform in the Azure variant's folder.
tfaz() { terraform -chdir="$REF/azure/terraform" "$@"; }

# venv_on: the Python environment for this run (made in Stage 0).
venv_on() { . "$REF/.venv-azure/bin/activate"; }

# note TEXT: add a line to the log.
note() { printf '\n--- %s  %s\n' "$(date '+%F %T')" "$*" | tee -a "$LOG"; }

# summary: count PASS and FAIL lines in the log so far.
summary() { printf 'PASS lines: %s\n' "$(grep -c '^PASS' "$LOG")"; grep '^FAIL' "$LOG" || echo "No failures so far."; }
