# Decision: what runs the daily build, and how it signs in

Status: accepted, 27 December 2026.

## Context

Every working day, after the ECB publishes its euro reference rates at about 16:00 CET, the
project must load that day's rates to bronze, check they are fresh, then build and test every
model on Azure Databricks. A day that is missed or fails must be run again later without
duplicating anything, and a failure that clears on its own must not wake anyone.

The run signs in to Databricks as a service principal, `sp-berka-airflow`, which reads
`berka.silver` and writes only the schemas it owns. Its secret is the one thing here an
attacker would want.

## What was tried

Airflow 3.4.1 in rootless Podman on this laptop, 27 December 2026: PostgreSQL 17, then the
API server, the DAG processor and the scheduler, each in its own container, with the
LocalExecutor. About 800 MB of memory; about 75 seconds from `scripts/airflow-up` to a running
scheduler.

| What | Seen |
| :--- | :--- |
| A week backfilled | `airflow backfill create` made five runs, 14 to 18 December (the schedule skips the weekend): 29 rates a day, 145 rows |
| The same week again | 145 rows, 145 distinct (day, currency): dlt merges, so nothing doubles |
| A holiday | 25 December: no rates loaded, and the run still passed |
| A failure that clears | Read on silver revoked: `dbt_build` failed, 5 errors; read granted again; the retry three minutes later passed, 53 of 53 |
| A failure that hid | A failed dlt load was carried over and loaded in place of the next day's rates: "loaded 0 rates", exit 0. Fixed: each load starts afresh |

## The two ways

| | Airflow in Podman (chosen here) | Lakeflow Jobs |
| :--- | :--- | :--- |
| Where it runs | This laptop. It runs only while the laptop is on and Airflow is up | In Databricks. Nothing to run or patch |
| How it signs in | An OAuth secret for the service principal, issued for 12 hours into Key Vault, revoked at the end of each sitting | "Databricks injects the `DBT_ACCESS_TOKEN` for the principal configured in the Run As field": no secret to keep |
| Backfill | `airflow backfill create --from-date --to-date`, one run per scheduled day | "A backfill runs your job multiple times with different parameters to recreate the job runs from an earlier date range" |
| Retries | Per task: `retries=2`, three minutes apart | Per task; "the default setting does not retry any tasks on task failure" |
| Running a failure again | Clear the task: it and what follows run again | "Repair run" runs "only unsuccessful tasks and their dependent tasks" |
| Reaching other systems | Anything the laptop can reach | What Databricks' network allows |
| Cost | The warehouse while dbt runs; nothing for Airflow but the laptop | The same warehouse, plus the dbt task's own compute: Premium Automated Serverless Compute, $0.47 per DBU-hour in North Europe (Azure retail prices, 27 December 2026) |
| Who keeps it working | Us: Airflow, PostgreSQL and the image | Databricks |
| Elsewhere | Airflow is the scheduler most banks already run, across every system they have | Databricks only |

## Decision

Airflow in Podman, for this project. The daily run crosses two systems (the ECB, then
Databricks), and Airflow is the orchestrator a bank's other systems already use. Running it
here, with its parts in containers, shows each of them.

Its secret is kept the way a bank keeps one:

| Rule | Here |
| :--- | :--- |
| One system of record | Key Vault. Podman's `shell` driver keeps no copy: it reads Key Vault each time a container starts |
| Short-lived | 12 hours, issued by `scripts/airflow-up`, revoked by `scripts/airflow-down`; Key Vault's copy disabled, and kept as a record |
| Never in plain sight | Pipes only: never a command line, a variable, a file in the project, the image, `.env` or the compose file |
| Least privilege | Only the scheduler mounts it, readable only by the `airflow` user. The service principal reads silver and writes only its own schemas |
| Local secrets too | Airflow's database password, Fernet key and JWT secret are random, made once, read from files |
| Audited | Key Vault's `AuditEvent` logs go to the storage account |

Not chosen:

- **Lakeflow Jobs**: it removes the secret altogether, which no laptop can match, and costs
  only a little compute. It would be the choice for a run that lives entirely in Databricks.
- **A personal access token**: it lasts as long as someone remembers it, and it is a person's,
  not the run's.

## Consequences

- The daily schedule runs only while Airflow is up, and the secret lasts 12 hours: days missed
  between sittings are backfilled. In a bank, Airflow runs all the time, on a server.
- The secret is the risk this setup adds. Move to a managed identity or workload identity
  federation, which need no secret at all, when Airflow moves off the laptop. Phase 5 does that
  for GitHub Actions.
- Look at this again if the run stops reaching outside Databricks: then Lakeflow Jobs.
