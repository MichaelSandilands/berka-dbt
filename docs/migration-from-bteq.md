# The star in BTEQ, and what dbt replaces

Many banks build their warehouse with Teradata BTEQ scripts, run in order by a scheduler. This
is Lab 01's star as such a chain, and the dbt piece that does each job instead.

Not run: there is no Teradata here. The BTEQ syntax follows Teradata's documentation (see
Sources).

## One script per table

`02_dim_account.bteq`, one of five:

```
.LOGON tdpid/UserName,Password

DELETE FROM star.dim_account;
.IF ERRORCODE <> 0 THEN .QUIT 8

INSERT INTO star.dim_account
SELECT account_id, frequency, opened_on
FROM silver.account;
.IF ERRORCODE <> 0 THEN .QUIT 8

.QUIT 0
```

Run as `bteq < 02_dim_account.bteq > 02_dim_account.log 2>&1`. The scheduler runs
`05_fact_transaction.bteq` only after the four dimensions' scripts have ended with 0.

A long script keeps a step's result in a volatile table, which lasts until the session ends:

```
CREATE VOLATILE TABLE owners AS (
    SELECT account_id, client_id FROM silver.disp WHERE role = 'owner'
) WITH DATA ON COMMIT PRESERVE ROWS;
```

## What dbt does instead

| In the BTEQ chain | In dbt |
| :--- | :--- |
| The order of scripts, kept by hand in the scheduler | `ref()`: dbt works out the order from the models themselves |
| `DELETE` then `INSERT`, written in every script | `materialized: table`: one line of config |
| `.IF ERRORCODE <> 0 THEN .QUIT 8` after every statement | dbt stops a model on its first error, and skips every model that depends on it |
| A volatile table for a step | An ephemeral model, or a CTE (Lab 05) |
| `.LOGON` with a user and password | A profile: OAuth for a person, a service principal for a job (Lab 07) |
| One log file per script | `dbt/logs/dbt.log` and `dbt/target/run_results.json`, for the whole run |
| Table names typed into each script | `source()` and `ref()`: rename a schema in one place |

## What it means for a migration

- **Run both, then compare.** Before the old chain is switched off, the new one runs beside it
  and every table is compared: same columns, same rows. Here, Lab 01's star is the old chain, and
  `tests/test_dbt_star.py` and the comparison on Free Edition are the parallel run.
- **The order becomes code.** A dependency missing from the scheduler is a silent wrong answer. A
  missing `ref()` fails to compile.
- **The password leaves the script.** No user or password is written in the project: the profile
  takes them from the person or the job.

## Sources

- Teradata: [Using BTEQ scripts to create database objects](https://docs.teradata.com/r/Enterprise_IntelliFlex_VMware/Database-Administration/Working-with-Tables-and-Views-Application-DBAs/Using-BTEQ-Scripts-to-Create-Database-Objects) (`.LOGON`, `.QUIT`, `bteq < file > log`)
- Teradata: [BTEQ IF, ELSEIF, ELSE and ENDIF](https://docs.teradata.com/r/Enterprise_IntelliFlex_Lake_VMware/Basic-Teradata-Query-Reference-20.00/BTEQ-Commands/BTEQ-Command-Descriptions/IF-ELSEIF-ELI-ELSE-and-ENDIF-EI) (`ERRORCODE`, `.QUIT` with a return code)
- Teradata: [Copying a table](https://docs.teradata.com/r/Lake-Database-Reference/Database-Administration/Working-with-Tables-and-Views-Application-DBAs/Copying-a-Table) (`WITH DATA`, `ON COMMIT PRESERVE ROWS`)
- dbt: [ref](https://docs.getdbt.com/reference/dbt-jinja-functions/ref) and [sources](https://docs.getdbt.com/docs/build/sources)
