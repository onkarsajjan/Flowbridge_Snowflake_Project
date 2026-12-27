# Flowbridge Supply Chain Pipeline

An end-to-end supply chain data pipeline on **Azure ADLS Gen2 + Snowflake**, with a
**Streamlit in Snowflake** dashboard and secure data sharing to a partner.

Setup instructions are in [setup.md](setup.md).

## Architecture

```mermaid
flowchart LR
    G[generate_data.py] --> A[ADLS Gen2 containers]
    A --> Q[Event Grid + Storage Queue]
    Q --> P[Snowpipe]
    P --> B[Bronze: raw_orders]
    B --> S1[Silver: stg_orders + dead_letter]
    S1 --> S2[Silver: star schema]
    S2 --> GD[Gold: dynamic tables]
    GD --> D[Streamlit dashboard]
    GD --> V[Serving: secure views]
    V --> R[Reader account]
```

## Repository layout

| Path | Purpose |
|---|---|
| `SQL_files/01_account_setup.sql` | Databases, schemas, warehouses, monitors, integrations |
| `SQL_files/02_bronze.sql` | File format, stage, raw table, Snowpipe |
| `SQL_files/03_silver_stage1.sql` | Validation, cleaning, dead letter table |
| `SQL_files/04_silver_stage2.sql` | Star schema (5 dimensions, 1 fact) |
| `SQL_files/05_gold.sql` | KPI dynamic tables |
| `SQL_files/06_serving.sql` | Secure views |
| `SQL_files/07_governance.sql` | Email alert for pipeline failures |
| `SQL_files/08_dev_to_prod.sql` | **One-time** promotion to PROD, share, reader account |
| `SQL_files/09_resume_and_verify.sql` | Restart PROD before a demo |
| `SQL_files/10_monitoring.sql` | Row counts, health checks, credit usage |
| `SQL_files/11_suspend_all.sql` | Stop all compute after a demo |
| `SQL_files/12_reader_account.sql` | Partner-side setup (run in the reader account) |
| `SQL_files/13_reset_data.sql` | **Deletes all data**, keeps objects |
| `SQL_files/14_resume_all.sql` | Resume DEV and PROD |
| `Python_files/generate_data.py` | Test data generator (uploads JSON to ADLS) |
| `Python_files/streamlit_app.py` | Dashboard (reads PROD gold layer) |
| `Sample_raw_files/` | Example input file |

## Data layers

| Layer | Objects | What happens |
|---|---|---|
| Bronze | `raw_orders` | Raw JSON is stored as received |
| Silver 1 | `stg_orders`, `dead_letter` | Records are validated, cleaned and de-duplicated |
| Silver 2 | `dim_*`, `fact_orders` | Star schema, SCD Type 1 |
| Gold | `agg_base` and 4 KPI tables | Refresh automatically |
| Serving | `vw_*` | Secure views for consumers |

## Daily use

| Goal | Script |
|---|---|
| Start a PROD demo | `09_resume_and_verify.sql` |
| Check counts, health, cost | `10_monitoring.sql` |
| Finish a demo | `11_suspend_all.sql` |

## Branching

Feature branches merge into `dev`. `dev` merges into `main` after testing.

## Known limitations

- Only the first element of the `items` array is loaded.
- If the newest record for a customer or warehouse has a blank name or location,
  the dimension shows `UNKNOWN` until a complete record arrives.
- Data tables, pipes and integrations use `IF NOT EXISTS`. Editing their
  definition and re-running a script will not change an existing object.
- The dashboard region list is fixed (North America, Europe, Asia Pacific).
