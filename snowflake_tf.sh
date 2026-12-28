#!/usr/bin/env bash
# Run with bash from the CDEBite project root. Do not source this file.
if [[ ${BASH_SOURCE[0]} != "$0" ]]; then
  echo 'Run with bash, do not source.' >&2
  return 2
fi
set +x
set -euo pipefail
umask 077
if [[ $# -lt 1 || $# -gt 2 || ! $1 =~ ^(plan|apply)$ || ${2:-keyring} != keyring ]]; then
  echo 'Usage: bash snowflake_tf.sh plan|apply [keyring]' >&2
  exit 2
fi
[[ -d terraform/snowflake ]] || { echo 'Run from the CDEBite project root.' >&2; exit 1; }
: "${SNOWFLAKE_ORGANIZATION_NAME:?Restore organization name}"
: "${SNOWFLAKE_ACCOUNT_NAME:?Restore account name}"
: "${SNOWFLAKE_USER:?Restore Snowflake user}"
export SNOWFLAKE_ORGANIZATION_NAME SNOWFLAKE_ACCOUNT_NAME SNOWFLAKE_USER
export SNOWFLAKE_ROLE=SYSADMIN
unset TF_CLI_ARGS TF_CLI_ARGS_apply TF_CLI_ARGS_plan TF_LOG TF_LOG_PROVIDER TF_LOG_CORE
key_dir="$HOME/.config/cdebite/snowflake"
mode=${2:-prompt}
if [[ $mode == keyring ]]; then
  command -v secret-tool >/dev/null || { echo 'secret-tool unavailable. Omit keyring to use prompts.' >&2; exit 1; }
fi

get_passphrase() {
  local value
  if [[ $mode == keyring ]]; then
    value=$(secret-tool lookup project cdebite-terraform role "$1") || {
      echo "No accessible keyring entry for $1." >&2
      return 1
    }
  else
    IFS= read -rs -p "$1 key passphrase: " value || return 1
    printf '\n' >&2
  fi
  [[ -n $value ]] || { echo "Empty passphrase for $1." >&2; return 1; }
  printf '%s' "$value"
}

SNOWFLAKE_PRIVATE_KEY_PASSPHRASE=$(get_passphrase SYSADMIN)
TF_VAR_role_admin_private_key_passphrase=$(get_passphrase USERADMIN)
SNOWFLAKE_PRIVATE_KEY=$(<"$key_dir/terraform_key.p8")
TF_VAR_role_admin_private_key=$(<"$key_dir/role_admin_key.p8")
[[ -n $SNOWFLAKE_PRIVATE_KEY && -n $TF_VAR_role_admin_private_key ]] || exit 1
export SNOWFLAKE_PRIVATE_KEY SNOWFLAKE_PRIVATE_KEY_PASSPHRASE
export TF_VAR_role_admin_private_key TF_VAR_role_admin_private_key_passphrase
if [[ $1 == plan ]]; then
  exec terraform -chdir=terraform/snowflake plan -input=false
fi
exec terraform -chdir=terraform/snowflake apply
