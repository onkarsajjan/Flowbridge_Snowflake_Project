# Setup Guide

Follow the steps in order.

## 1. Prerequisites

- Azure subscription with permission to grant consent and assign roles
- Snowflake account with the `ACCOUNTADMIN` role
- Python 3 and Git

## 2. Azure (before running SQL)

1. **Storage account** `flowbridgeprojectadls2`, with _Hierarchical namespace_ enabled.
2. **Containers**: `supply-chain-raw-dev` and `supply-chain-raw-prod`.
3. **Queue**: `flowbridge-supply-chain-queue`.
4. **Resource provider**: Subscription > _Resource providers_ > register `Microsoft.EventGrid`.
5. **Event subscription**: Storage account > _Events_ > _+ Event Subscription_
    - Event schema: **Event Grid Schema** (not CloudEvents)
    - Event type: **Blob Created** only
    - Endpoint type: **Storage Queue**, then pick the queue above
6. **Tenant ID**: Microsoft Entra ID > _Overview_.

## 3. Values to change if your environment differs

| Value                    | Current                      | Files      |
| ------------------------ | ---------------------------- | ---------- |
| Storage account          | `flowbridgeprojectadls2`     | 01, 02, 08 |
| Tenant ID                | `e265df5c-...`               | 01         |
| Snowflake user           | `ONKAR267`                   | 07         |
| Alert emails             | two Gmail addresses          | 07, 08     |
| Reader account password  | placeholder, **must change** | 08         |
| Reader account locator   | `TH01482`                    | 08         |
| Provider org and account | placeholders                 | 12         |

## 4. Run `01_account_setup.sql`, then give Snowflake access

Do this for **both** `DESC` outputs (storage and notification integration):

1. Open `AZURE_CONSENT_URL` in a browser and click **Accept**.
2. Note `AZURE_MULTI_TENANT_APP_NAME`. Search Azure using the part **before the underscore**.
3. Storage account > _Access Control (IAM)_ > _Add role assignment_:

| Integration                         | Role                           |
| ----------------------------------- | ------------------------------ |
| `flowbridge_adls_integration`       | Storage Blob Data Reader       |
| `flowbridge_azure_notification_int` | Storage Queue Data Contributor |

Wait about 10 minutes for the roles to apply.

## 5. Python data generator

```bash
python -m venv .venv
.venv\Scripts\activate          # macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
```

Copy the connection string from _Access keys_, then set it in the same terminal:

```powershell
$env:AZURE_STORAGE_CONNECTION_STRING = "<paste here>"      # PowerShell
```

```bash
export AZURE_STORAGE_CONNECTION_STRING='<paste here>'      # macOS/Linux
```

## 6. Build DEV

Run in Snowsight, one file at a time:

1. `02_bronze.sql`
2. `python Python_files/generate_data.py --env dev --mode historical`
3. `03_silver_stage1.sql`
4. `04_silver_stage2.sql`
5. `05_gold.sql`
6. `06_serving.sql`
7. `07_governance.sql` (verify your email first)

After a few minutes, expect about 300 rows in `raw_orders`, about 270 in
`stg_orders` and about 30 in `dead_letter`.

## 7. Promote to PROD (once)

1. Set the reader password in `08_dev_to_prod.sql`. Do not commit it.
2. Run `08_dev_to_prod.sql`. **Running it again deletes PROD data.**
3. `python Python_files/generate_data.py --env prod --mode historical`

## 8. Dashboard

Snowsight > _Projects_ > _Streamlit_ > _+ Streamlit App_

- Database `FLOWBRIDGE_PROD_DB`, schema `SERVING_SCH`
- Warehouse `FLOWBRIDGE_ANALYTICS_WH`
- Paste `Python_files/streamlit_app.py` and click **Run**

## 9. Partner access (optional)

Log in to the reader account (URL from `SHOW MANAGED ACCOUNTS`) and run
`12_reader_account.sql`.

## 10. Demo day

1. `09_resume_and_verify.sql`
2. `python Python_files/generate_data.py --env prod --mode continuous`
3. Watch the dashboard and `10_monitoring.sql`
4. `Ctrl+C`, close the dashboard tab, run `11_suspend_all.sql`

Restarting the generator reuses the same order IDs, so existing orders are
updated instead of the row count growing.

## Troubleshooting

| Problem                            | Check                                                       |
| ---------------------------------- | ----------------------------------------------------------- |
| `LIST @stage` is denied            | Consent and Blob Data Reader role                           |
| Files uploaded but not loaded      | Queue role, Blob Created subscription, `SYSTEM$PIPE_STATUS` |
| Old files not loaded               | `ALTER PIPE ... REFRESH` covers the last 7 days only        |
| Pipe paused over 14 days           | `SYSTEM$PIPE_FORCE_RESUME` (see file 09)                    |
| Task never runs after a long pause | `SHOW STREAMS`: if `STALE` is true, recreate the stream     |
| No alert email                     | Address verified, alert resumed                             |

## Costs that continue after suspending

Snowflake and Azure storage are still billed. Any query, dashboard visit or
reader-account query wakes a warehouse again.
