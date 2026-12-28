#!/usr/bin/env bash
# Run from the CDEBite project root with bash.
(
  set +x
  set -eu
  umask 077

  # The first argument selects the environment. The rest go to dbt.
  case "${1:-}" in
    dev|test) target="$1"; shift ;;
    *) echo "Usage: bash scripts/dbt_nonprod.sh dev|test [dbt command]" >&2; exit 2 ;;
  esac
  for arg in "$@"; do
    case "$arg" in
      --target|--target=*|-t*|--profiles-dir*|--project-dir*)
        echo "The wrapper sets the target and project paths." >&2; exit 2 ;;
    esac
  done
  for file in dbt/dbt_project.yml dbt/profiles.yml; do
    [[ -r "$file" ]] || { echo "Missing $file. Check the project root." >&2; exit 1; }
  done

  export CDEBITE_DBT_DEV_USER=CDEBITE_DBT_NONPROD
  export CDEBITE_DBT_DEV_KEY_PATH="$HOME/.config/cdebite/snowflake/dbt_nonprod_key.p8"
  [[ -s "$CDEBITE_DBT_DEV_KEY_PATH" ]] || { echo "Missing dbt nonprod key." >&2; exit 1; }

  if [[ -z ${CDEBITE_DBT_ACCOUNT:-} ]]; then
    if [[ -n ${SNOWFLAKE_ORGANIZATION_NAME:-} && -n ${SNOWFLAKE_ACCOUNT_NAME:-} ]]; then
      CDEBITE_DBT_ACCOUNT="$SNOWFLAKE_ORGANIZATION_NAME-$SNOWFLAKE_ACCOUNT_NAME"
    else
      read -rp "Snowflake account (organization-account): " CDEBITE_DBT_ACCOUNT
    fi
  fi
  export CDEBITE_DBT_ACCOUNT
  : "${CDEBITE_DBT_ACCOUNT:?Missing account identifier}"

  IFS= read -rs -p "dbt nonprod key passphrase: " DBT_ENV_SECRET_CDEBITE_DEV_PASSPHRASE
  printf '\n'
  : "${DBT_ENV_SECRET_CDEBITE_DEV_PASSPHRASE:?Missing passphrase}"
  export DBT_ENV_SECRET_CDEBITE_DEV_PASSPHRASE

  # Forward the requested dbt command. With no arguments, check the connection.
  if (( $# == 0 )); then
    set -- debug
  fi
  uv run --no-sync dbt "$@" --project-dir dbt --profiles-dir dbt --target "$target"
)
