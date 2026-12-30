"""ECB rates to bronze, then the dbt project on Azure, every working day after the ECB publishes.

The DAG only runs commands. The logic lives in berka-dbt, where it is typed and tested, and is
installed in the image from the lockfile. Every task runs as the service principal
sp-berka-airflow: its secret is a file Podman mounts, read by berka-dbt, never by the DAG.
"""

from datetime import timedelta

import pendulum
from airflow.providers.smtp.notifications.smtp import SmtpNotifier
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

BERKA = "/opt/berka/.venv/bin/berka-dbt"
# The day each run is for, to dbt: a backfill of 14 December checks 14 December, not today.
AS_OF = "--vars '{as_of: {{ ds }}}'"

# When a task has failed for good, after its retries, the on-call hears, through the connection
# smtp_default. The log the mail links to ends with what failed and whom to tell.
ALERT = SmtpNotifier(
    to="berka-oncall@example.com",
    from_email="airflow@example.com",
    subject="berka_daily: {{ ti.task_id }} failed for {{ ds }}",
    html_content=(
        "<p>{{ ti.task_id }} failed for {{ ds }}, after {{ ti.try_number }} tries.</p>"
        '<p><a href="{{ ti.log_url }}">Its log</a> ends with what failed and whom to tell.</p>'
    ),
)


@dag(
    schedule="30 16 * * 1-5",  # 16:30 Monday to Friday, after the ECB publishes at about 16:00
    start_date=pendulum.datetime(2026, 12, 1, tz="Europe/Berlin"),
    catchup=False,  # missed days are a backfill: a person decides to run them
    max_active_runs=1,  # one scheduled run at a time
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=3),
        # One slot, shared by every task of every run, scheduled or backfill: only one writes
        # to Azure at a time. A backfill counts its runs apart from max_active_runs.
        "pool": "databricks",
        "on_failure_callback": ALERT,
    },
    tags=["berka-dbt"],
)
def berka_daily() -> None:
    """Load the day's ECB rates, check they're fresh, then build and test on Azure."""
    load = BashOperator(
        task_id="load_ecb",
        bash_command=BERKA + " load-ecb --date {{ ds }}",
        execution_timeout=timedelta(minutes=30),
    )
    # The TARGET calendar, then the checks that read it: has the newest working day its rates?
    fresh = BashOperator(
        task_id="check_freshness",
        bash_command=f"{BERKA} dbt build --target azure --select target_closing_days+ {AS_OF}",
    )
    # The address system's new files, then Lab 03's MERGEs: every change recorded by the run's
    # time. A rerun loads nothing twice.
    history = BashOperator(
        task_id="load_history",
        bash_command=BERKA + " load-history --recorded-by {{ ts }}",
        execution_timeout=timedelta(minutes=30),
    )
    build = BashOperator(
        task_id="dbt_build",
        bash_command=f"{BERKA} dbt build --target azure --selector production {AS_OF}",
        execution_timeout=timedelta(hours=1),
    )
    # One after another: nothing is built on rates that didn't load.
    load >> fresh >> build
    history >> build


berka_daily()
