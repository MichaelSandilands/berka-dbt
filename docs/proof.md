# The proof: one client's move, from a file to both snapshots

The checkpoint of Phase 4: change one client's address at the source, let Airflow run the
pipeline on Azure, and show both addresses with the right dates.

## What happened

1. **The source.** Client 1 had lived at Žižkova 481, Týn nad Vltavou, since 1 January 1993.
   The address system recorded a move to Vinohradská 12, Praha, from 28 December 2026, and
   delivered it as a file to the landing volume:

       client_id,street,city,postcode,valid_from,recorded_at,is_synthetic
       1,Vinohradská 12,Praha,120 00,2026-12-28,<recorded at>,true

2. **The run.** The next run of `berka_daily` loaded it, as `sp-berka-airflow`:

       history.address_changes: 1 inserted, 0 updated
       history.client_address_type1: 0 inserted, 1 updated
       history.client_address_type2: 1 inserted, 1 updated

   COPY INTO skipped the first extract, which it had loaded before. `dbt_build` then
   snapshotted the Type 1 table and passed every test.

3. **The result.**

   The Type 2 table, and the snapshot that dates each version by the move:

   | client_id | street | valid from | valid to |
   | --- | --- | --- | --- |
   | 1 | Žižkova 481 | 1993-01-01 | 2026-12-28 |
   | 1 | Vinohradská 12 | 2026-12-28 | 9999-12-31 |

   The snapshot that dates each version by when the pipeline saw it: the old address ends, and
   the new one starts, at the run that loaded the file.

## Why the two dates differ

The bank knows two times for a move: when it happened (28 December) and when it found out (the
run). The Type 2 table and `client_address_by_date` keep the first, for questions such as
"where did this client live on the day of this payment?". `client_address_by_check` keeps the
second, for "what did our reports say on that day?". Keeping both is bitemporal history:
Lab 03 (`lab/03-keeping-history-*.ipynb`) explains why a bank needs it.

## Running it again

The same run, cleared and run again, loaded nothing: 0 inserted, 0 updated, in all three
tables.
