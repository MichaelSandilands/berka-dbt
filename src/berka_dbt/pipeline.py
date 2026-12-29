"""What the Airflow DAG runs: `berka-dbt load-ecb --date DAY`, and `berka-dbt dbt ARGS`.

Settings that aren't secret come from the environment (the compose file sets them from .env).
The service principal's secret is read from the file Podman mounts, only when it's needed,
and goes no further than this process: never into a command line, a log or a child's start-up
environment.
"""

import argparse
import os
import shutil
from collections.abc import Sequence
from datetime import date
from pathlib import Path

import dlt
from dbt.cli.main import dbtRunner

from berka_dbt import credentials, quality
from berka_dbt.ecb import load_rates

SECRETS = Path(os.environ.get("BERKA_SECRETS_DIR", "/run/secrets"))
# Where dbt writes its records of a run: the image sets DBT_PROJECT_DIR.
DBT_TARGET = Path(os.environ.get("DBT_PROJECT_DIR", "dbt")) / "target"
CLIENT_SECRET = "databricks_client_secret"  # the Podman secret's name, and its file's
DBT_SECRET_VAR = (
    "DBT_ENV_SECRET_DATABRICKS_CLIENT_SECRET"  # dbt hides DBT_ENV_SECRET_* values
)


class MissingSetting(RuntimeError):
    """A setting or secret the pipeline needs isn't there."""


def setting(name: str) -> str:
    """Return a setting from the environment, or say which one is missing."""
    value = os.environ.get(name, "")
    if not value:
        raise MissingSetting(f"{name} isn't set: see .env.example")
    return value


def read_secret(name: str) -> str:
    """Return a secret from its file, without its trailing newline. Never logs its value."""
    path = SECRETS / name
    try:
        value = path.read_text().strip()
    except FileNotFoundError:
        raise MissingSetting(
            f"no secret {name} at {path}: start Airflow with scripts/airflow-up"
        ) from None
    if not value:
        raise MissingSetting(f"the secret {name} is empty")
    return value


def databricks_destination() -> object:
    """The Databricks destination for dlt, signed in as the service principal."""
    return dlt.destinations.databricks(
        credentials={
            "server_hostname": setting("AZURE_DATABRICKS_HOST"),
            "http_path": setting("AZURE_DATABRICKS_HTTP_PATH"),
            "catalog": "berka",
            "client_id": setting("DATABRICKS_CLIENT_ID"),
            "client_secret": read_secret(CLIENT_SECRET),
        }
    )


def run_dbt(args: Sequence[str]) -> int:
    """Run dbt in this process, with the secret where profiles.yml looks for it.

    If the run fails after it started, end the log with what failed and whom to tell.
    """
    os.environ[DBT_SECRET_VAR] = read_secret(CLIENT_SECRET)
    try:
        result = dbtRunner().invoke(list(args))
    finally:
        del os.environ[DBT_SECRET_VAR]
    if result.success:
        return 0
    if hasattr(
        getattr(result, "result", None), "results"
    ):  # it ran, so it wrote its records
        print(quality.report(quality.failures(DBT_TARGET)))
    return 1


def main(argv: Sequence[str] | None = None) -> int:
    """The command line: `load-ecb`, `dbt`, and on the laptop `issue-secret`, `podman-secrets`, `revoke-secret`."""
    parser = argparse.ArgumentParser(prog="berka-dbt")
    commands = parser.add_subparsers(dest="command", required=True)
    load = commands.add_parser("load-ecb", help="load one day's ECB rates to bronze")
    load.add_argument("--date", type=date.fromisoformat, required=True)
    dbt = commands.add_parser("dbt", help="run dbt as the service principal")
    dbt.add_argument("args", nargs=argparse.REMAINDER)
    commands.add_parser("issue-secret", help="a new short-lived secret, into Key Vault")
    commands.add_parser("revoke-secret", help="revoke the service principal's secrets")
    commands.add_parser(
        "podman-secrets", help="Airflow's own secrets, and Key Vault's for Podman"
    )
    options = parser.parse_args(argv)
    if options.command == "podman-secrets":
        made = credentials.local_secrets()
        credentials.vault_secret(setting("AZURE_KEY_VAULT"), shutil.which("az") or "az")
        print(
            f"made {', '.join(made) or 'no new local secrets'}; {credentials.PODMAN_SECRET} reads Key Vault"
        )
        return 0
    if options.command in ("issue-secret", "revoke-secret"):
        vault, client_id = setting("AZURE_KEY_VAULT"), setting("DATABRICKS_CLIENT_ID")
        if options.command == "issue-secret":
            print(
                f"issued a secret into {vault}; it expires {credentials.issue(vault, client_id)}"
            )
        else:
            print(f"revoked {credentials.revoke(vault, client_id)} secret(s)")
        return 0
    if options.command == "load-ecb":
        rows = load_rates(
            options.date, databricks_destination(), setting("ECB_DATASET")
        )
        print(f"loaded {rows} rates for {options.date}")
        return 0
    return run_dbt(options.args)
