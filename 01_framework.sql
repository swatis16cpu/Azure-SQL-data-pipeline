/*
  Azure data pipeline project
  01: staging tables (loaded by Azure Data Factory), warehouse tables, ETL metadata and lineage
  Run in Azure Data Studio, SSMS or VS Code. Safe to re-run.
*/

IF SCHEMA_ID('staging') IS NULL EXEC('CREATE SCHEMA staging');
IF SCHEMA_ID('dw')      IS NULL EXEC('CREATE SCHEMA dw');
IF SCHEMA_ID('etl')     IS NULL EXEC('CREATE SCHEMA etl');

DROP TABLE IF EXISTS dw.fact_orders, dw.dim_customer, dw.dim_product;
DROP TABLE IF EXISTS staging.orders, staging.customers, staging.products;
DROP TABLE IF EXISTS etl.rejected_rows, etl.load_audit, etl.pipeline_run, etl.lineage;

-- ---------- Staging: everything is text, so the file load never fails on bad values ----------
CREATE TABLE staging.customers (
    row_id        INT IDENTITY(1,1) PRIMARY KEY,
    customer_id   NVARCHAR(50)  NULL,
    customer_name NVARCHAR(200) NULL,
    email         NVARCHAR(200) NULL,
    city          NVARCHAR(100) NULL,
    signup_date   NVARCHAR(50)  NULL,
    load_ts       DATETIME2     NOT NULL DEFAULT SYSUTCDATETIME()
);

CREATE TABLE staging.products (
    row_id       INT IDENTITY(1,1) PRIMARY KEY,
    product_id   NVARCHAR(50)  NULL,
    product_name NVARCHAR(200) NULL,
    category     NVARCHAR(100) NULL,
    unit_price   NVARCHAR(50)  NULL,
    load_ts      DATETIME2     NOT NULL DEFAULT SYSUTCDATETIME()
);

CREATE TABLE staging.orders (
    row_id       INT IDENTITY(1,1) PRIMARY KEY,
    order_id     NVARCHAR(50) NULL,
    customer_id  NVARCHAR(50) NULL,
    product_id   NVARCHAR(50) NULL,
    order_date   NVARCHAR(50) NULL,
    quantity     NVARCHAR(50) NULL,
    discount_pct NVARCHAR(50) NULL,
    load_ts      DATETIME2    NOT NULL DEFAULT SYSUTCDATETIME()
);

-- ---------- Warehouse (typed, validated) ----------
CREATE TABLE dw.dim_customer (
    customer_key  INT IDENTITY(1,1) PRIMARY KEY,
    customer_id   INT           NOT NULL UNIQUE,
    customer_name NVARCHAR(200) NULL,
    email         NVARCHAR(200) NOT NULL,
    city          NVARCHAR(100) NULL,
    signup_date   DATE          NULL
);

CREATE TABLE dw.dim_product (
    product_key  INT IDENTITY(1,1) PRIMARY KEY,
    product_id   INT           NOT NULL UNIQUE,
    product_name NVARCHAR(200) NULL,
    category     NVARCHAR(100) NULL,
    unit_price   DECIMAL(10,2) NOT NULL
);

CREATE TABLE dw.fact_orders (
    order_key    INT IDENTITY(1,1) PRIMARY KEY,
    order_id     INT           NOT NULL UNIQUE,
    customer_key INT           NOT NULL REFERENCES dw.dim_customer(customer_key),
    product_key  INT           NOT NULL REFERENCES dw.dim_product(product_key),
    order_date   DATE          NOT NULL,
    quantity     INT           NOT NULL,
    unit_price   DECIMAL(10,2) NOT NULL,
    discount_pct DECIMAL(5,2)  NOT NULL,
    revenue      DECIMAL(12,2) NOT NULL
);

-- ---------- ETL metadata ----------
CREATE TABLE etl.pipeline_run (
    run_id      INT IDENTITY(1,1) PRIMARY KEY,
    started_at  DATETIME2     NOT NULL DEFAULT SYSUTCDATETIME(),
    finished_at DATETIME2     NULL,
    status      VARCHAR(12)   NOT NULL,   -- RUNNING / SUCCEEDED / FAILED
    message     NVARCHAR(500) NULL
);

CREATE TABLE etl.load_audit (
    audit_id      INT IDENTITY(1,1) PRIMARY KEY,
    run_id        INT          NOT NULL REFERENCES etl.pipeline_run(run_id),
    step_name     VARCHAR(60)  NOT NULL,
    source_table  VARCHAR(60)  NOT NULL,
    target_table  VARCHAR(60)  NOT NULL,
    rows_read     INT          NOT NULL,
    rows_loaded   INT          NOT NULL,
    rows_rejected INT          NOT NULL
);

CREATE TABLE etl.rejected_rows (
    reject_id    INT IDENTITY(1,1) PRIMARY KEY,
    run_id       INT          NOT NULL REFERENCES etl.pipeline_run(run_id),
    source_table VARCHAR(60)  NOT NULL,
    source_key   VARCHAR(50)  NOT NULL,   -- staging row_id
    reason       VARCHAR(100) NOT NULL
);

-- One row per column-to-column hop: source -> target
CREATE TABLE etl.lineage (
    lineage_id          INT IDENTITY(1,1) PRIMARY KEY,
    source_object       VARCHAR(100) NOT NULL,
    source_column       VARCHAR(100) NOT NULL,
    target_object       VARCHAR(100) NOT NULL,
    target_column       VARCHAR(100) NOT NULL,
    step_name           VARCHAR(60)  NOT NULL,
    transformation_rule VARCHAR(300) NOT NULL
);

-- ---------- Lineage seed ----------
-- Hop 1: file -> staging (generated for every staging column)
INSERT etl.lineage (source_object, source_column, target_object, target_column, step_name, transformation_rule)
SELECT CONCAT(c.TABLE_NAME, '.csv'), c.COLUMN_NAME, CONCAT('staging.', c.TABLE_NAME), c.COLUMN_NAME,
       'ADF Copy', 'Loaded as text with no changes'
FROM INFORMATION_SCHEMA.COLUMNS c
WHERE c.TABLE_SCHEMA = 'staging' AND c.COLUMN_NAME NOT IN ('row_id', 'load_ts');

-- Hop 2: staging -> warehouse
INSERT etl.lineage (source_object, source_column, target_object, target_column, step_name, transformation_rule) VALUES
 ('staging.customers','customer_id',  'dw.dim_customer','customer_id',  'usp_run_pipeline','TRY_CAST to INT; reject if invalid or duplicate (first row kept)'),
 ('staging.customers','customer_name','dw.dim_customer','customer_name','usp_run_pipeline','TRIM'),
 ('staging.customers','email',        'dw.dim_customer','email',        'usp_run_pipeline','TRIM and lower-case; reject if not a valid email pattern'),
 ('staging.customers','city',         'dw.dim_customer','city',         'usp_run_pipeline','TRIM'),
 ('staging.customers','signup_date',  'dw.dim_customer','signup_date',  'usp_run_pipeline','TRY_CAST to DATE; invalid dates become NULL'),
 ('staging.products','product_id',    'dw.dim_product','product_id',    'usp_run_pipeline','TRY_CAST to INT; reject if invalid or duplicate (first row kept)'),
 ('staging.products','product_name',  'dw.dim_product','product_name',  'usp_run_pipeline','TRIM'),
 ('staging.products','category',      'dw.dim_product','category',      'usp_run_pipeline','TRIM'),
 ('staging.products','unit_price',    'dw.dim_product','unit_price',    'usp_run_pipeline','TRY_CAST to DECIMAL(10,2); reject if missing or <= 0'),
 ('staging.orders','order_id',        'dw.fact_orders','order_id',      'usp_run_pipeline','TRY_CAST to INT; reject if invalid or duplicate (first row kept)'),
 ('staging.orders','customer_id',     'dw.fact_orders','customer_key',  'usp_run_pipeline','Look up dw.dim_customer; reject if customer not found'),
 ('staging.orders','product_id',      'dw.fact_orders','product_key',   'usp_run_pipeline','Look up dw.dim_product; reject if product not found'),
 ('staging.orders','order_date',      'dw.fact_orders','order_date',    'usp_run_pipeline','TRY_CAST to DATE; reject if invalid'),
 ('staging.orders','quantity',        'dw.fact_orders','quantity',      'usp_run_pipeline','TRY_CAST to INT; reject if missing or <= 0'),
 ('staging.orders','discount_pct',    'dw.fact_orders','discount_pct',  'usp_run_pipeline','TRY_CAST to DECIMAL(5,2); blank becomes 0; reject if outside 0-100'),
 ('dw.dim_product','unit_price',      'dw.fact_orders','unit_price',    'usp_run_pipeline','Copied from the product dimension at load time'),
 ('staging.orders','quantity',        'dw.fact_orders','revenue',       'usp_run_pipeline','revenue = quantity x unit_price x (1 - discount_pct / 100)'),
 ('staging.orders','discount_pct',    'dw.fact_orders','revenue',       'usp_run_pipeline','revenue = quantity x unit_price x (1 - discount_pct / 100)'),
 ('dw.dim_product','unit_price',      'dw.fact_orders','revenue',       'usp_run_pipeline','revenue = quantity x unit_price x (1 - discount_pct / 100)');

SELECT COUNT(*) AS lineage_rows FROM etl.lineage;
