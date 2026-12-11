# Azure Data Pipeline with Data Quality Checks and Column-Level Lineage

An end-to-end data pipeline on Azure. Source CSV files land in Blob Storage, **Azure Data Factory** loads them into **Azure SQL Database**, and a stored procedure validates, transforms and loads a star schema. Every run is logged, every rejected row is recorded with a reason, and column-level lineage is stored in SQL so any metric can be traced back to its source file.

**Tech stack:** Azure Data Factory, Azure Blob Storage, Azure SQL Database, T-SQL, Python (data generation only)

## Why this project

Reporting is only as trustworthy as the data behind it. This project shows how to build the foundation under a BI layer:

- Load raw files without failing on bad values
- Validate and transform them into a typed, modelled warehouse
- Account for every source row as either loaded or rejected, with a reason
- Document where each warehouse column comes from and how it is derived

## Architecture

```mermaid
flowchart LR
    A[CSV files<br/>customers, products, orders] --> B[Azure Blob Storage<br/>raw container]
    B --> C[Azure Data Factory<br/>ForEach + Copy activity]
    C --> D[(staging.* in Azure SQL<br/>all columns as text)]
    D --> E[etl.usp_run_pipeline<br/>validate and transform]
    E --> F[(dw.dim_customer<br/>dw.dim_product<br/>dw.fact_orders)]
    E --> G[(etl.pipeline_run<br/>etl.load_audit<br/>etl.rejected_rows)]
    H[(etl.lineage)] -.documents.-> E
    F --> I[Power BI]
```

## Data model

| Table | Grain | Purpose |
|---|---|---|
| `staging.customers`, `staging.products`, `staging.orders` | One source row | Raw text copy of each file |
| `dw.dim_customer` | One customer | Cleaned customer attributes |
| `dw.dim_product` | One product | Cleaned product attributes and unit price |
| `dw.fact_orders` | One order | Quantity, price, discount and revenue |
| `etl.pipeline_run` | One pipeline run | Status and timings |
| `etl.load_audit` | One step per run | Rows read, loaded and rejected |
| `etl.rejected_rows` | One rejected row | Source table, row id and reason |
| `etl.lineage` | One column-to-column hop | Source, target and transformation rule |

**Metric definition:** `revenue = quantity x unit_price x (1 - discount_pct / 100)`, using the unit price from `dw.dim_product`.

## Data quality rules

| Table | Rule | Action |
|---|---|---|
| customers | Invalid or duplicate `customer_id`, invalid email | Rejected and logged |
| customers | Name or city with extra spaces | Trimmed |
| products | Invalid or duplicate `product_id`, missing or non-positive price | Rejected and logged |
| orders | Invalid or duplicate `order_id`, invalid date, quantity <= 0, discount outside 0-100 | Rejected and logged |
| orders | Customer or product not in the dimensions | Rejected and logged |
| orders | Blank discount | Treated as 0 |

For duplicates, the first row is kept and later ones are rejected.

## Repository contents

```
.
├── README.md
├── generate_csv.py                    # creates sample source files with deliberate problems
├── 01_framework.sql                   # staging, warehouse, ETL metadata and lineage tables
├── 02_pipeline_and_monitoring.sql     # stored procedure, monitoring views, lineage queries
└── screenshots/                       # pipeline run, results and lineage output
```

## How to run it

### Prerequisites
- An Azure subscription with a storage account, an Azure SQL Database and an Azure Data Factory
- Python 3 (to generate the sample files)
- VS Code with the SQL Server (mssql) extension, or SQL Server Management Studio

### Steps
1. **Generate the data.** Run `python generate_csv.py`. This creates `data/customers.csv`, `data/products.csv` and `data/orders.csv`.
2. **Upload to Blob Storage.** Create a container named `raw` and upload the three files.
3. **Create the database objects.** Run `01_framework.sql`, then run the `CREATE PROCEDURE` and view batches of `02_pipeline_and_monitoring.sql` (everything before the `EXEC` line).
4. **Build the Data Factory pipeline** `pl_load_sales`:
   - Linked services for Blob Storage and Azure SQL Database
   - A delimited-text dataset with a `file_name` parameter, and a SQL dataset with a `table_name` parameter
   - A **ForEach** over `[{"file":"customers.csv","table":"staging.customers"},{"file":"products.csv","table":"staging.products"},{"file":"orders.csv","table":"staging.orders"}]`
   - Inside it, a **Copy** activity (source `@item().file`, sink `@item().table`, pre-copy script `TRUNCATE TABLE @{item().table}`)
   - After the loop, a **Stored procedure** activity that runs `etl.usp_run_pipeline`
5. **Run the pipeline** with Debug or a trigger, and check the Monitor tab.
6. **Inspect the results** with the queries at the end of `02_pipeline_and_monitoring.sql`.

Make sure the SQL server firewall allows your client IP and Azure services. Delete the resource group when you finish to avoid charges.

## Example queries

Run summary with reconciliation:
```sql
SELECT * FROM etl.v_run_summary
WHERE run_id = (SELECT MAX(run_id) FROM etl.pipeline_run);
```

Rejections by reason:
```sql
SELECT * FROM etl.v_reject_summary
WHERE run_id = (SELECT MAX(run_id) FROM etl.pipeline_run)
ORDER BY rows_rejected DESC;
```

Trace `fact_orders.revenue` back to its source files (recursive lineage query):
```sql
;WITH trace AS (
    SELECT l.*, 0 AS depth FROM etl.lineage l
    WHERE l.target_object = 'dw.fact_orders' AND l.target_column = 'revenue'
    UNION ALL
    SELECT l.*, t.depth + 1 FROM etl.lineage l
    JOIN trace t ON l.target_object = t.source_object AND l.target_column = t.source_column
)
SELECT depth, source_object, source_column, target_object, target_column, transformation_rule
FROM trace ORDER BY depth;
```

## Results

> Replace this section with your own numbers and screenshots after you run the pipeline.

| Table | Rows read | Rows loaded | Rows rejected |
|---|---|---|---|
| customers | | | |
| products | | | |
| orders | | | |

![Data Factory pipeline run](screenshots/adf_pipeline_run.png)
![Run summary and reconciliation](screenshots/run_summary.png)
![Lineage trace for revenue](screenshots/lineage_trace.png)

## Design decisions

- **Staging as text.** Loading everything as text means a bad value never fails the file load. Type conversion happens in SQL with `TRY_CAST`, where bad rows can be logged.
- **Reject, don't delete.** Invalid rows are written to `etl.rejected_rows` with a reason, so data issues can be reviewed and fixed at the source.
- **Whole run in one transaction.** If any step fails, the warehouse rolls back to its previous state, and the failure is recorded in `etl.pipeline_run`.
- **Lineage as data.** Storing lineage in a table makes it queryable, so impact analysis ("what depends on this column?") is a SQL query rather than a diagram.

## Limitations and next steps

- The load is a full refresh. An incremental load using a watermark column would scale better.
- Lineage is maintained by hand and must be updated when the procedure changes.
- The data is synthetic, generated by `generate_csv.py`.
- Possible additions: failure alerts in Azure Monitor, a Power BI report on `dw.fact_orders`, and the Data Factory pipeline JSON committed to this repo.
