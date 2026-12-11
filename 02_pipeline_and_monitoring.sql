/*
  Azure data pipeline project
  02: transformation procedure (called by Azure Data Factory), monitoring views, lineage queries
  Run script 01 first. Run each GO-separated batch in order.
  Before you EXEC the procedure, load the three CSV files into staging with Azure Data Factory.
*/

CREATE OR ALTER PROCEDURE etl.usp_run_pipeline
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    DECLARE @run_id INT;

    INSERT etl.pipeline_run (status) VALUES ('RUNNING');
    SET @run_id = SCOPE_IDENTITY();

    BEGIN TRY
        BEGIN TRANSACTION;

        DELETE FROM dw.fact_orders;
        DELETE FROM dw.dim_customer;
        DELETE FROM dw.dim_product;

        DROP TABLE IF EXISTS #cust, #prod, #ord;

        -- ================= Customers =================
        SELECT *,
               CASE WHEN customer_id IS NULL THEN 'Invalid customer_id'
                    WHEN rn > 1 THEN 'Duplicate customer_id'
                    WHEN ISNULL(email, '') NOT LIKE '%_@_%._%' THEN 'Invalid email'
               END AS reject_reason
        INTO #cust
        FROM (
            SELECT s.row_id,
                   TRY_CAST(s.customer_id AS INT)   AS customer_id,
                   TRIM(s.customer_name)            AS customer_name,
                   LOWER(TRIM(s.email))             AS email,
                   TRIM(s.city)                     AS city,
                   TRY_CAST(s.signup_date AS DATE)  AS signup_date,
                   ROW_NUMBER() OVER (PARTITION BY TRY_CAST(s.customer_id AS INT) ORDER BY s.row_id) AS rn
            FROM staging.customers s
        ) x;

        INSERT etl.rejected_rows (run_id, source_table, source_key, reason)
        SELECT @run_id, 'staging.customers', CAST(row_id AS VARCHAR(50)), reject_reason
        FROM #cust WHERE reject_reason IS NOT NULL;

        INSERT dw.dim_customer (customer_id, customer_name, email, city, signup_date)
        SELECT customer_id, customer_name, email, city, signup_date
        FROM #cust WHERE reject_reason IS NULL;

        INSERT etl.load_audit (run_id, step_name, source_table, target_table, rows_read, rows_loaded, rows_rejected)
        SELECT @run_id, 'Load customers', 'staging.customers', 'dw.dim_customer', COUNT(*),
               ISNULL(SUM(CASE WHEN reject_reason IS NULL THEN 1 ELSE 0 END), 0),
               ISNULL(SUM(CASE WHEN reject_reason IS NOT NULL THEN 1 ELSE 0 END), 0)
        FROM #cust;

        -- ================= Products =================
        SELECT *,
               CASE WHEN product_id IS NULL THEN 'Invalid product_id'
                    WHEN rn > 1 THEN 'Duplicate product_id'
                    WHEN unit_price IS NULL OR unit_price <= 0 THEN 'Missing or invalid unit_price'
               END AS reject_reason
        INTO #prod
        FROM (
            SELECT s.row_id,
                   TRY_CAST(s.product_id AS INT)         AS product_id,
                   TRIM(s.product_name)                  AS product_name,
                   TRIM(s.category)                      AS category,
                   TRY_CAST(s.unit_price AS DECIMAL(10,2)) AS unit_price,
                   ROW_NUMBER() OVER (PARTITION BY TRY_CAST(s.product_id AS INT) ORDER BY s.row_id) AS rn
            FROM staging.products s
        ) x;

        INSERT etl.rejected_rows (run_id, source_table, source_key, reason)
        SELECT @run_id, 'staging.products', CAST(row_id AS VARCHAR(50)), reject_reason
        FROM #prod WHERE reject_reason IS NOT NULL;

        INSERT dw.dim_product (product_id, product_name, category, unit_price)
        SELECT product_id, product_name, category, unit_price
        FROM #prod WHERE reject_reason IS NULL;

        INSERT etl.load_audit (run_id, step_name, source_table, target_table, rows_read, rows_loaded, rows_rejected)
        SELECT @run_id, 'Load products', 'staging.products', 'dw.dim_product', COUNT(*),
               ISNULL(SUM(CASE WHEN reject_reason IS NULL THEN 1 ELSE 0 END), 0),
               ISNULL(SUM(CASE WHEN reject_reason IS NOT NULL THEN 1 ELSE 0 END), 0)
        FROM #prod;

        -- ================= Orders =================
        SELECT *,
               CASE WHEN order_id IS NULL THEN 'Invalid order_id'
                    WHEN rn > 1 THEN 'Duplicate order_id'
                    WHEN order_date IS NULL THEN 'Invalid order_date'
                    WHEN quantity IS NULL OR quantity <= 0 THEN 'Invalid quantity'
                    WHEN discount_pct < 0 OR discount_pct > 100 THEN 'Discount outside 0-100'
                    WHEN NOT EXISTS (SELECT 1 FROM dw.dim_customer c WHERE c.customer_id = x.customer_id) THEN 'Unknown customer'
                    WHEN NOT EXISTS (SELECT 1 FROM dw.dim_product p WHERE p.product_id = x.product_id) THEN 'Unknown product'
               END AS reject_reason
        INTO #ord
        FROM (
            SELECT s.row_id,
                   TRY_CAST(s.order_id AS INT)       AS order_id,
                   TRY_CAST(s.customer_id AS INT)    AS customer_id,
                   TRY_CAST(s.product_id AS INT)     AS product_id,
                   TRY_CAST(s.order_date AS DATE)    AS order_date,
                   TRY_CAST(s.quantity AS INT)       AS quantity,
                   ISNULL(TRY_CAST(NULLIF(TRIM(s.discount_pct), '') AS DECIMAL(5,2)), 0) AS discount_pct,
                   ROW_NUMBER() OVER (PARTITION BY TRY_CAST(s.order_id AS INT) ORDER BY s.row_id) AS rn
            FROM staging.orders s
        ) x;

        INSERT etl.rejected_rows (run_id, source_table, source_key, reason)
        SELECT @run_id, 'staging.orders', CAST(row_id AS VARCHAR(50)), reject_reason
        FROM #ord WHERE reject_reason IS NOT NULL;

        INSERT dw.fact_orders (order_id, customer_key, product_key, order_date, quantity, unit_price, discount_pct, revenue)
        SELECT o.order_id, c.customer_key, p.product_key, o.order_date, o.quantity, p.unit_price, o.discount_pct,
               CAST(o.quantity * p.unit_price * (1 - o.discount_pct / 100.0) AS DECIMAL(12,2))
        FROM #ord o
        JOIN dw.dim_customer c ON c.customer_id = o.customer_id
        JOIN dw.dim_product  p ON p.product_id  = o.product_id
        WHERE o.reject_reason IS NULL;

        INSERT etl.load_audit (run_id, step_name, source_table, target_table, rows_read, rows_loaded, rows_rejected)
        SELECT @run_id, 'Load orders', 'staging.orders', 'dw.fact_orders', COUNT(*),
               ISNULL(SUM(CASE WHEN reject_reason IS NULL THEN 1 ELSE 0 END), 0),
               ISNULL(SUM(CASE WHEN reject_reason IS NOT NULL THEN 1 ELSE 0 END), 0)
        FROM #ord;

        COMMIT TRANSACTION;

        UPDATE etl.pipeline_run
        SET status = 'SUCCEEDED', finished_at = SYSUTCDATETIME(), message = 'Completed'
        WHERE run_id = @run_id;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;

        UPDATE etl.pipeline_run
        SET status = 'FAILED', finished_at = SYSUTCDATETIME(), message = LEFT(ERROR_MESSAGE(), 500)
        WHERE run_id = @run_id;

        THROW;
    END CATCH;
END;
GO

-- ---------- Monitoring ----------
CREATE OR ALTER VIEW etl.v_run_summary
AS
SELECT r.run_id, r.started_at, r.status, a.step_name, a.source_table, a.target_table,
       a.rows_read, a.rows_loaded, a.rows_rejected,
       CASE WHEN a.rows_read = a.rows_loaded + a.rows_rejected THEN 'OK' ELSE 'MISMATCH' END AS reconciled
FROM etl.pipeline_run r
LEFT JOIN etl.load_audit a ON a.run_id = r.run_id;
GO

CREATE OR ALTER VIEW etl.v_reject_summary
AS
SELECT run_id, source_table, reason, COUNT(*) AS rows_rejected
FROM etl.rejected_rows
GROUP BY run_id, source_table, reason;
GO

-- ---------- Run it (after ADF has loaded staging) ----------
EXEC etl.usp_run_pipeline;

SELECT * FROM etl.v_run_summary WHERE run_id = (SELECT MAX(run_id) FROM etl.pipeline_run);
SELECT * FROM etl.v_reject_summary WHERE run_id = (SELECT MAX(run_id) FROM etl.pipeline_run) ORDER BY rows_rejected DESC;

-- Quick sanity check on the loaded fact table
SELECT COUNT(*) AS orders_loaded, SUM(revenue) AS total_revenue FROM dw.fact_orders;

-- ---------- Lineage: trace dw.fact_orders.revenue back to the source files ----------
;WITH trace AS (
    SELECT l.*, 0 AS depth
    FROM etl.lineage l
    WHERE l.target_object = 'dw.fact_orders' AND l.target_column = 'revenue'
    UNION ALL
    SELECT l.*, t.depth + 1
    FROM etl.lineage l
    JOIN trace t ON l.target_object = t.source_object AND l.target_column = t.source_column
)
SELECT depth, source_object, source_column, target_object, target_column, step_name, transformation_rule
FROM trace
ORDER BY depth, source_object;

-- Impact analysis: if orders.csv.quantity changes, what is affected downstream?
;WITH impact AS (
    SELECT l.*, 0 AS depth
    FROM etl.lineage l
    WHERE l.source_object = 'orders.csv' AND l.source_column = 'quantity'
    UNION ALL
    SELECT l.*, i.depth + 1
    FROM etl.lineage l
    JOIN impact i ON l.source_object = i.target_object AND l.source_column = i.target_column
)
SELECT depth, source_object, source_column, target_object, target_column
FROM impact
ORDER BY depth;
