# The star schema

## Grain

One row in `fact_transaction` is one transaction posted to one account, exactly as
`berka.silver.trans` holds it: 1,056,320 rows.

## Tables

| Table | One row per | Key | Rows |
| :--- | :--- | :--- | ---: |
| `fact_transaction` | transaction | `transaction_id` | 1,056,320 |
| `dim_date` | calendar day, 1 January 1993 to 31 December 1998 | `date_key` (`yyyymmdd`) | 2,191 |
| `dim_account` | account | `account_key` | 4,500 |
| `dim_client` | client, owner or authorised user | `client_key` | 5,369 |
| `dim_district` | district | `district_key` | 77 |

Each dimension's key is the MD5 hash of its business key, so a rebuild gives the same keys.

The fact names one person, the account's owner. Joining every client on the account would
count each transaction on a shared account twice: 1,262,625 rows instead of 1,056,320.

`dim_district` plays two roles. `account_district_key` is the district of the account's
branch. `owner_district_key` is where its owner lives. They differ for 409 accounts.

## Diagram

```mermaid
erDiagram
    dim_date ||--o{ fact_transaction : "dated"
    dim_account ||--o{ fact_transaction : "posted to"
    dim_client ||--o{ fact_transaction : "owned by"
    dim_district ||--o{ fact_transaction : "account district"
    dim_district ||--o{ fact_transaction : "owner district"

    fact_transaction {
        int transaction_id
        int date_key FK
        string account_key FK
        string owner_key FK
        string account_district_key FK
        string owner_district_key FK
        string direction
        string operation
        string k_symbol
        decimal amount
        decimal balance_after
    }
    dim_date {
        int date_key PK
        date calendar_date
        int year
        int quarter
        int month
        string month_name
        int day_of_month
        int day_of_week
        string day_name
        boolean is_weekend
    }
    dim_account {
        string account_key PK
        int account_id
        string frequency
        date opened_on
    }
    dim_client {
        string client_key PK
        int client_id
        string gender
        date birth_date
    }
    dim_district {
        string district_key PK
        int district_id
        string district_name
        string region
        int inhabitants
        int average_salary
    }
```

## Reconciled with silver

Three reports, each asked of the star and of silver, give identical answers:

| Report | Question |
| :--- | :--- |
| `yearly_flows` | Transactions and money per year, in and out |
| `region_flows` | The same, by the account's region and the owner's home region |
| `frequency_gender_flows` | The same, by statement frequency and the owner's gender |
