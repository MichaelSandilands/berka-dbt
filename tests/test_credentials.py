import json
import subprocess
from typing import Any

import pytest

from berka_dbt import credentials, pipeline

SECRET = "not-a-real-secret"


class Clis:
    """Stands in for the databricks and az CLIs: records each command, answers as they would."""

    def __init__(self, sp_secrets: int = 1, in_vault: bool = True) -> None:
        self.commands: list[list[str]] = []
        self.inputs: list[str | None] = []
        self.sp_secrets = sp_secrets
        self.in_vault = in_vault

    def __call__(
        self, command: list[str], **kwargs: Any
    ) -> subprocess.CompletedProcess[str]:
        self.commands.append(command)
        self.inputs.append(kwargs.get("input"))
        answers = {
            ("databricks", "service-principals"): [{"id": "123", "applicationId": "app-id"}],
            ("databricks", "service-principal-secrets-proxy", "create"): {
                "id": "s1", "secret": SECRET, "expire_time": "2026-12-28T06:00:00Z",
            },
            ("databricks", "service-principal-secrets-proxy", "list"): [{"id": f"s{i}"} for i in range(self.sp_secrets)],
            ("az", "keyvault", "secret", "list"): [credentials.VAULT_SECRET] if self.in_vault else [],
        }  # fmt: skip
        out = next(
            (a for key, a in answers.items() if tuple(command[: len(key)]) == key), None
        )
        return subprocess.CompletedProcess(
            command, 0, json.dumps(out) if out is not None else ""
        )


def test_the_secret_travels_only_through_the_pipe() -> None:
    clis = Clis()
    assert credentials.issue("kv-test", "app-id", clis) == "2026-12-28T06:00:00Z"
    assert all(SECRET not in " ".join(c) for c in clis.commands)
    store = clis.commands[-1]
    assert store[:4] == ["az", "keyvault", "secret", "set"]
    assert store[store.index("--file") + 1] == "/dev/stdin"
    assert store[store.index("--expires") + 1] == "2026-12-28T06:00:00Z"
    assert clis.inputs[-1] == SECRET


def test_it_lasts_twelve_hours_and_is_issued_as_you() -> None:
    clis = Clis()
    credentials.issue("kv-test", "app-id", clis)
    create = clis.commands[1]
    assert create[create.index("--lifetime") + 1] == "43200s"
    assert all(
        c[c.index("--profile") + 1] == "azure"
        for c in clis.commands
        if c[0] == "databricks"
    )


def test_revoke_removes_every_secret_and_disables_the_vaults_copy() -> None:
    clis = Clis(sp_secrets=2)
    assert credentials.revoke("kv-test", "app-id", clis) == 2
    deleted = [
        c[4]
        for c in clis.commands
        if c[1:3] == ["service-principal-secrets-proxy", "delete"]
    ]
    assert deleted == ["s0", "s1"]
    disable = clis.commands[-1]
    assert disable[:4] == ["az", "keyvault", "secret", "set-attributes"]
    assert disable[disable.index("--enabled") + 1] == "false"


def test_revoke_with_nothing_to_revoke_does_nothing() -> None:
    clis = Clis(sp_secrets=0, in_vault=False)
    assert credentials.revoke("kv-test", "app-id", clis) == 0
    assert not any("delete" in c or "set-attributes" in c for c in clis.commands)


def test_an_unknown_service_principal_says_so() -> None:
    def nobody(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(command, 0, "[]")

    with pytest.raises(LookupError, match="app-id"):
        credentials.issue("kv-test", "app-id", nobody)


def test_the_command_line_reads_its_settings(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    calls: list[tuple[str, str, str]] = []

    def issue(vault: str, client_id: str) -> str:
        calls.append(("issue", vault, client_id))
        return "2026-12-28T06:00:00Z"

    def revoke(vault: str, client_id: str) -> int:
        calls.append(("revoke", vault, client_id))
        return 1

    monkeypatch.setenv("AZURE_KEY_VAULT", "kv-test")
    monkeypatch.setenv("DATABRICKS_CLIENT_ID", "app-id")
    monkeypatch.setattr(credentials, "issue", issue)
    monkeypatch.setattr(credentials, "revoke", revoke)
    assert pipeline.main(["issue-secret"]) == 0
    assert pipeline.main(["revoke-secret"]) == 0
    assert calls == [("issue", "kv-test", "app-id"), ("revoke", "kv-test", "app-id")]
    out = capsys.readouterr().out
    assert "expires 2026-12-28T06:00:00Z" in out and "revoked 1 secret(s)" in out


class Podman:
    """Stands in for podman: which secrets exist, and what each command was given."""

    def __init__(self, existing: set[str]) -> None:
        self.existing = existing
        self.created: dict[str, str] = {}
        self.commands: list[list[str]] = []

    def __call__(
        self, command: list[str], **kwargs: Any
    ) -> subprocess.CompletedProcess[str]:
        self.commands.append(command)
        if command[:3] == ["podman", "secret", "exists"]:
            return subprocess.CompletedProcess(
                command, 0 if command[3] in self.existing else 1
            )
        if command[:3] == ["podman", "secret", "create"]:
            self.created[command[-2]] = kwargs["input"]
        return subprocess.CompletedProcess(command, 0)


def test_local_secrets_are_random_made_once_and_never_an_argument() -> None:
    podman = Podman(existing=set())
    made = credentials.local_secrets(podman)
    assert made == [
        "airflow_db_password",
        "airflow_db_conn",
        "airflow_fernet_key",
        "airflow_jwt_secret",
    ]
    password = podman.created["airflow_db_password"]
    assert len(password) >= 40 and password != "airflow"
    assert (
        podman.created["airflow_db_conn"]
        == f"postgresql+psycopg2://airflow:{password}@postgres/airflow"
    )
    assert all(
        v not in " ".join(c) for c in podman.commands for v in podman.created.values()
    )
    assert credentials.local_secrets(Podman(existing=set(made))) == []


def test_podman_reads_the_service_principals_secret_from_key_vault() -> None:
    podman = Podman(existing=set())
    credentials.vault_secret("kv-test", "/usr/bin/az", podman)
    assert podman.commands[0] == [
        "podman",
        "secret",
        "rm",
        "--ignore",
        credentials.PODMAN_SECRET,
    ]
    command = podman.commands[1]
    assert "--replace" not in command
    options = command[command.index("--driver-opts") + 1]
    assert command[command.index("--driver") + 1] == "shell"
    assert "lookup=/usr/bin/az keyvault secret show --vault-name kv-test" in options
    assert f"--name {credentials.VAULT_SECRET}" in options
    assert "store=cat >/dev/null" in options
    assert command[-2] == credentials.PODMAN_SECRET


def test_podman_secrets_on_the_command_line(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("AZURE_KEY_VAULT", "kv-test")
    monkeypatch.setattr(credentials, "local_secrets", lambda: ["airflow_fernet_key"])
    monkeypatch.setattr(credentials, "vault_secret", lambda vault, az: None)
    assert pipeline.main(["podman-secrets"]) == 0
    assert (
        "made airflow_fernet_key; databricks_client_secret reads Key Vault"
        in capsys.readouterr().out
    )
