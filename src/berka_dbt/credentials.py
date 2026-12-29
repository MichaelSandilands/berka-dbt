"""A short-lived OAuth secret for the service principal: issued into Key Vault, then revoked.

Runs on the laptop, as you. Your Databricks sign-in issues the secret; your az sign-in stores it
in Key Vault, with the same expiry. The secret goes from one to the other through a pipe: never
a command-line argument (anyone can read those with ps), a shell variable, a file or a log.
Revoking removes every secret the service principal has, so none is left standing, and disables
Key Vault's copy.
"""

import base64
import json
import os
import secrets
import subprocess
from collections.abc import Callable
from datetime import timedelta
from typing import Any

VAULT_SECRET = "databricks-sp-berka-airflow"  # the secret's name in Key Vault
LIFETIME = timedelta(hours=12)  # one sitting: a new secret each time Airflow starts
PROFILE = [
    "--profile",
    "azure",
]  # your own Databricks sign-in, never the service principal's

Run = Callable[..., subprocess.CompletedProcess[str]]


def databricks(run: Run, *args: str) -> Any:
    """Run a Databricks CLI command as you, and return its JSON answer."""
    done = run(
        ["databricks", *args, *PROFILE, "--output", "json"],
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(done.stdout) if done.stdout.strip() else None


def service_principal_id(run: Run, client_id: str) -> str:
    """The workspace's id for the service principal whose application id is `client_id`."""
    found = databricks(
        run, "service-principals", "list", "--filter", f'applicationId eq "{client_id}"'
    )
    if not found:
        raise LookupError(f"no service principal with application id {client_id}")
    return str(found[0]["id"])


def issue(vault: str, client_id: str, run: Run = subprocess.run) -> str:
    """Issue a secret that lasts LIFETIME and store it in Key Vault. Returns when it expires."""
    sp = service_principal_id(run, client_id)
    seconds = f"{int(LIFETIME.total_seconds())}s"
    answer = databricks(
        run, "service-principal-secrets-proxy", "create", sp, "--lifetime", seconds
    )
    expires = str(answer["expire_time"])
    run(
        [
            "az", "keyvault", "secret", "set", "--vault-name", vault, "--name", VAULT_SECRET,
            "--file", "/dev/stdin", "--expires", expires,
            "--content-type", "Databricks OAuth secret for sp-berka-airflow",
            "--tags", f"databricks-secret-id={answer['id']}", "--output", "none",
        ],
        input=answer["secret"],  # through the pipe: the only place the secret travels
        text=True,
        check=True,
    )  # fmt: skip
    return expires


def revoke(vault: str, client_id: str, run: Run = subprocess.run) -> int:
    """Revoke every secret the service principal has, and disable Key Vault's copy. Returns how many."""
    sp = service_principal_id(run, client_id)
    listed = databricks(run, "service-principal-secrets-proxy", "list", sp) or []
    for secret in listed:
        run(
            [
                "databricks",
                "service-principal-secrets-proxy",
                "delete",
                sp,
                str(secret["id"]),
                *PROFILE,
            ],
            check=True,
        )
    names = run(
        [
            "az",
            "keyvault",
            "secret",
            "list",
            "--vault-name",
            vault,
            "--query",
            "[].name",
            "--output",
            "json",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    if VAULT_SECRET in json.loads(names.stdout):
        # Disabled, not deleted: each sitting's version stays in Key Vault as a record, expired
        # and unusable, and the next sitting adds a version under the same name. (A deleted
        # secret would block the name until purged.)
        run(
            [
                "az", "keyvault", "secret", "set-attributes", "--vault-name", vault,
                "--name", VAULT_SECRET, "--enabled", "false", "--output", "none",
            ],
            check=True,
        )  # fmt: skip
    return len(listed)


PODMAN_SECRET = (
    "databricks_client_secret"  # what the compose file mounts in the scheduler
)


def podman_secret(name: str, value: str, run: Run) -> None:
    """Make a Podman secret from a value, through a pipe."""
    run(
        ["podman", "secret", "create", name, "-"],
        input=value,
        text=True,
        check=True,
        stdout=subprocess.DEVNULL,
    )


def has_podman_secret(name: str, run: Run) -> bool:
    """Whether Podman already has a secret with this name."""
    return run(["podman", "secret", "exists", name], check=False).returncode == 0


def local_secrets(run: Run = subprocess.run) -> list[str]:
    """Make Airflow's own secrets, once: random, never a default. Returns those it made.

    They guard only this laptop's Airflow, so they stay in Podman's store here. The database's
    password and the connection string that holds it are made from the same value.
    """
    made = []
    if not has_podman_secret("airflow_db_password", run):
        password = secrets.token_urlsafe(32)
        podman_secret("airflow_db_password", password, run)
        podman_secret(
            "airflow_db_conn",
            f"postgresql+psycopg2://airflow:{password}@postgres/airflow",
            run,
        )
        made += ["airflow_db_password", "airflow_db_conn"]
    if not has_podman_secret("airflow_fernet_key", run):
        podman_secret(
            "airflow_fernet_key", base64.urlsafe_b64encode(os.urandom(32)).decode(), run
        )
        made.append("airflow_fernet_key")
    if not has_podman_secret("airflow_jwt_secret", run):
        podman_secret("airflow_jwt_secret", secrets.token_urlsafe(48), run)
        made.append("airflow_jwt_secret")
    return made


def vault_secret(vault: str, az: str, run: Run = subprocess.run) -> None:
    """Point Podman's databricks_client_secret at Key Vault, keeping no copy of its own.

    Podman's shell driver runs `lookup` each time a container that uses the secret is made, so
    each use is a Key Vault read, as you. Podman stores nothing: `store` throws its input away.
    """
    lookup = f"{az} keyvault secret show --vault-name {vault} --name {VAULT_SECRET} --query value --output tsv"
    options = (
        f"lookup={lookup},store=cat >/dev/null,delete=true,list=echo {PODMAN_SECRET}"
    )
    # Not `create --replace`: with no secret to replace, Podman 6.2 fails ("secret is ambiguous").
    run(
        ["podman", "secret", "rm", "--ignore", PODMAN_SECRET],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    run(
        [
            "podman",
            "secret",
            "create",
            "--driver",
            "shell",
            "--driver-opts",
            options,
            PODMAN_SECRET,
            "-",
        ],
        input="kept in Key Vault",  # Podman wants something to store; the driver discards it
        text=True,
        check=True,
        stdout=subprocess.DEVNULL,
    )
