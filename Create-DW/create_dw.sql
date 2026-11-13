-- =====================================================================
-- create_dw.sql
-- DS3003 & DS3004 Data Warehousing & BI - Practical Project (Fall 2026)
-- Creates the star schema of the retail DW and the working tables used
-- by the MESHJOIN program. Running this script again removes the old
-- copy first (view, fact, dimensions, working tables) and starts clean.
--
-- Default database name: retail_dw. If you use another name, change the
-- two lines in STEP 0 and type the same name when the program asks for it.
-- =====================================================================

-- ---------------------------------------------------------------------
-- STEP 0: database
-- ---------------------------------------------------------------------
CREATE DATABASE IF NOT EXISTS retail_dw
    CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
USE retail_dw;

-- ---------------------------------------------------------------------
-- STEP 1: remove any old copy (view first, then tables in FK order:
--         the fact table and the bonus Live_Cache refer to the dimensions,
--         so they go first)
-- ---------------------------------------------------------------------
DROP VIEW  IF EXISTS STORE_QUARTERLY_SALES;
DROP TABLE IF EXISTS Fact_Sales;
DROP TABLE IF EXISTS Live_Cache;
DROP TABLE IF EXISTS Dim_Customer;
DROP TABLE IF EXISTS Dim_Product;
DROP TABLE IF EXISTS Dim_Supplier;
DROP TABLE IF EXISTS Dim_Store;
DROP TABLE IF EXISTS Dim_Time;
DROP TABLE IF EXISTS shed_table;
DROP TABLE IF EXISTS periodic_sales_data;
DROP TABLE IF EXISTS customer_master_data;
DROP TABLE IF EXISTS product_master_data;

-- Business keys (customer_id, product_id, transaction_id, supplier_id) use
-- utf8mb4_bin: exact, case-sensitive comparison, the same rule as Python.
-- Example: product codes 85123A and 85123a are two different products.

-- =====================================================================
-- STAR SCHEMA: DIMENSIONS
-- =====================================================================

-- Who bought: one row per customer (attributes from Customer Master Data)
CREATE TABLE Dim_Customer (
    customer_key               INT UNSIGNED NOT NULL AUTO_INCREMENT,
    customer_id                VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    gender                     VARCHAR(10) NOT NULL,
    age_group                  VARCHAR(10) NOT NULL,
    occupation                 VARCHAR(20) NOT NULL,
    city_category              CHAR(1)     NOT NULL,
    stay_in_current_city_years VARCHAR(5)  NOT NULL,
    marital_status             VARCHAR(10) NOT NULL,
    CONSTRAINT pk_dim_customer PRIMARY KEY (customer_key),
    CONSTRAINT uq_dim_customer_id UNIQUE (customer_id),
    CONSTRAINT ck_dim_customer_city CHECK (city_category IN ('A', 'B', 'C'))
) ENGINE = InnoDB;

-- What was bought: one row per product
CREATE TABLE Dim_Product (
    product_key      INT UNSIGNED NOT NULL AUTO_INCREMENT,
    product_id       VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    product_name     VARCHAR(255) NOT NULL,
    product_category VARCHAR(30)  NOT NULL,
    CONSTRAINT pk_dim_product PRIMARY KEY (product_key),
    CONSTRAINT uq_dim_product_id UNIQUE (product_id)
) ENGINE = InnoDB;

-- Who supplied it: one row per supplier (5 suppliers)
CREATE TABLE Dim_Supplier (
    supplier_key  SMALLINT UNSIGNED NOT NULL AUTO_INCREMENT,
    supplier_id   VARCHAR(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    supplier_name VARCHAR(50) NOT NULL,
    CONSTRAINT pk_dim_supplier PRIMARY KEY (supplier_key),
    CONSTRAINT uq_dim_supplier_id UNIQUE (supplier_id)
) ENGINE = InnoDB;

-- Where it was sold: one row per store (5 stores, store 1 = Online / Web)
CREATE TABLE Dim_Store (
    store_key  SMALLINT UNSIGNED NOT NULL AUTO_INCREMENT,
    store_id   TINYINT UNSIGNED NOT NULL,
    store_name VARCHAR(50) NOT NULL,
    city       VARCHAR(30) NOT NULL,
    CONSTRAINT pk_dim_store PRIMARY KEY (store_key),
    CONSTRAINT uq_dim_store_id UNIQUE (store_id),
    CONSTRAINT ck_dim_store_id CHECK (store_id BETWEEN 1 AND 5)
) ENGINE = InnoDB;

-- When it was sold: one row per hour that has sales.
-- time_key = YYYYMMDDHH (e.g. 2010120108 = 1 Dec 2010, 08:00-08:59).
-- All time parts are stored as columns so queries never re-read the timestamp.
--   day_of_week : 1 = Monday ... 7 = Sunday
--   day_type    : Weekday (Monday-Friday) or Weekend (Saturday-Sunday)
--   season      : Spring Mar-May / Summer Jun-Aug / Fall Sep-Nov / Winter Dec-Feb
--   half_year   : H1 January-June / H2 July-December
--   quarter     : calendar quarter 1-4
CREATE TABLE Dim_Time (
    time_key     INT UNSIGNED NOT NULL,
    full_date    DATE     NOT NULL,
    hour         TINYINT UNSIGNED NOT NULL,
    day_of_month TINYINT UNSIGNED NOT NULL,
    month        TINYINT UNSIGNED NOT NULL,
    month_name   VARCHAR(10) NOT NULL,
    quarter      TINYINT UNSIGNED NOT NULL,
    year         SMALLINT UNSIGNED NOT NULL,
    day_of_week  TINYINT UNSIGNED NOT NULL,
    day_name     VARCHAR(10) NOT NULL,
    day_type     VARCHAR(7)  NOT NULL,
    season       VARCHAR(6)  NOT NULL,
    half_year    VARCHAR(3)  NOT NULL,
    CONSTRAINT pk_dim_time PRIMARY KEY (time_key),
    CONSTRAINT uq_dim_time_date_hour UNIQUE (full_date, hour),
    CONSTRAINT ck_dim_time_hour    CHECK (hour BETWEEN 0 AND 23),
    CONSTRAINT ck_dim_time_month   CHECK (month BETWEEN 1 AND 12),
    CONSTRAINT ck_dim_time_quarter CHECK (quarter BETWEEN 1 AND 4),
    CONSTRAINT ck_dim_time_dow     CHECK (day_of_week BETWEEN 1 AND 7),
    CONSTRAINT ck_dim_time_daytype CHECK (day_type IN ('Weekday', 'Weekend')),
    CONSTRAINT ck_dim_time_season  CHECK (season IN ('Spring', 'Summer', 'Fall', 'Winter')),
    CONSTRAINT ck_dim_time_half    CHECK (half_year IN ('H1', 'H2'))
) ENGINE = InnoDB;

-- =====================================================================
-- STAR SCHEMA: FACT
-- One row = one transaction = one product in one shopping cart.
-- revenue = quantity x unit_price, computed in consolidation (Section 6.2).
-- source_record_id identifies the source row ('ON-<line of online file>' or
-- 'PE-<staging_id>'); its UNIQUE key stops the same row being loaded twice
-- (the raw file contains identical duplicate rows, so transaction_id +
-- product_id alone cannot do this).
-- =====================================================================
CREATE TABLE Fact_Sales (
    sales_key        BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    source_record_id VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    transaction_id   VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    customer_key     INT UNSIGNED      NOT NULL,
    product_key      INT UNSIGNED      NOT NULL,
    supplier_key     SMALLINT UNSIGNED NOT NULL,
    store_key        SMALLINT UNSIGNED NOT NULL,
    time_key         INT UNSIGNED      NOT NULL,
    quantity         INT UNSIGNED      NOT NULL,
    revenue          DECIMAL(14, 3)    NOT NULL,
    sales_mode       VARCHAR(8)  NOT NULL,
    processing_mode  VARCHAR(14) NOT NULL,
    CONSTRAINT pk_fact_sales PRIMARY KEY (sales_key),
    CONSTRAINT uq_fact_source_record UNIQUE (source_record_id),
    CONSTRAINT fk_fact_customer FOREIGN KEY (customer_key) REFERENCES Dim_Customer (customer_key),
    CONSTRAINT fk_fact_product  FOREIGN KEY (product_key)  REFERENCES Dim_Product  (product_key),
    CONSTRAINT fk_fact_supplier FOREIGN KEY (supplier_key) REFERENCES Dim_Supplier (supplier_key),
    CONSTRAINT fk_fact_store    FOREIGN KEY (store_key)    REFERENCES Dim_Store    (store_key),
    CONSTRAINT fk_fact_time     FOREIGN KEY (time_key)     REFERENCES Dim_Time     (time_key),
    CONSTRAINT ck_fact_quantity CHECK (quantity > 0),
    CONSTRAINT ck_fact_revenue  CHECK (revenue > 0),
    CONSTRAINT ck_fact_sales_mode CHECK (sales_mode IN ('Online', 'Periodic')),
    CONSTRAINT ck_fact_processing CHECK (processing_mode IN ('NEAR_REAL_TIME', 'PERIODIC'))
) ENGINE = InnoDB;

CREATE INDEX ix_fact_transaction ON Fact_Sales (transaction_id);

-- =====================================================================
-- SECTION 16 BONUS: Live_Cache (used only when main.py runs with --live-cache)
-- A Live (online) result waits here after both MESHJOIN passes, with its
-- surrogate keys already resolved, and is copied into Fact_Sales during a
-- non-peak period; the copied rows are deleted in the same transaction.
-- Periodic results never enter this table (CHECK constraints below).
-- source_record_id is UNIQUE here and in Fact_Sales, so a source row can be
-- in the DW only once.
-- =====================================================================
CREATE TABLE Live_Cache (
    cache_id         BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    source_record_id VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    transaction_id   VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    customer_key     INT UNSIGNED      NOT NULL,
    product_key      INT UNSIGNED      NOT NULL,
    supplier_key     SMALLINT UNSIGNED NOT NULL,
    store_key        SMALLINT UNSIGNED NOT NULL,
    time_key         INT UNSIGNED      NOT NULL,
    quantity         INT UNSIGNED      NOT NULL,
    revenue          DECIMAL(14, 3)    NOT NULL,
    sales_mode       VARCHAR(8)  NOT NULL,
    processing_mode  VARCHAR(14) NOT NULL,
    cached_at        DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    CONSTRAINT pk_live_cache PRIMARY KEY (cache_id),
    CONSTRAINT uq_cache_source_record UNIQUE (source_record_id),
    CONSTRAINT fk_cache_customer FOREIGN KEY (customer_key) REFERENCES Dim_Customer (customer_key),
    CONSTRAINT fk_cache_product  FOREIGN KEY (product_key)  REFERENCES Dim_Product  (product_key),
    CONSTRAINT fk_cache_supplier FOREIGN KEY (supplier_key) REFERENCES Dim_Supplier (supplier_key),
    CONSTRAINT fk_cache_store    FOREIGN KEY (store_key)    REFERENCES Dim_Store    (store_key),
    CONSTRAINT fk_cache_time     FOREIGN KEY (time_key)     REFERENCES Dim_Time     (time_key),
    CONSTRAINT ck_cache_quantity   CHECK (quantity > 0),
    CONSTRAINT ck_cache_revenue    CHECK (revenue > 0),
    CONSTRAINT ck_cache_sales_mode CHECK (sales_mode = 'Online'),
    CONSTRAINT ck_cache_processing CHECK (processing_mode = 'NEAR_REAL_TIME')
) ENGINE = InnoDB;

CREATE INDEX ix_cache_transaction ON Live_Cache (transaction_id);

-- =====================================================================
-- WORKING TABLES (not part of the star; used by the ETL program)
-- =====================================================================

-- Master Data R, kept on disk. MESHJOIN reads it 500 rows at a time,
-- ordered by the primary key.
CREATE TABLE customer_master_data (
    customer_id                VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    gender                     VARCHAR(10) NOT NULL,
    age_group                  VARCHAR(10) NOT NULL,
    occupation                 VARCHAR(20) NOT NULL,
    city_category              CHAR(1)     NOT NULL,
    stay_in_current_city_years VARCHAR(5)  NOT NULL,
    marital_status             VARCHAR(10) NOT NULL,
    CONSTRAINT pk_customer_md PRIMARY KEY (customer_id)
) ENGINE = InnoDB;

CREATE TABLE product_master_data (
    product_id       VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    product_name     VARCHAR(255) NOT NULL,
    product_category VARCHAR(30)  NOT NULL,
    supplier_id      VARCHAR(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    supplier_name    VARCHAR(50)  NOT NULL,
    CONSTRAINT pk_product_md PRIMARY KEY (product_id)
) ENGINE = InnoDB;

-- Periodic staging table (Section 5.3). staging_id follows the sorted order;
-- release_hour = group 0..47; released = 1 once the group has been extracted.
CREATE TABLE periodic_sales_data (
    staging_id     INT UNSIGNED NOT NULL AUTO_INCREMENT,
    transaction_id VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    customer_id    VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    product_id     VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    quantity       INT UNSIGNED   NOT NULL,
    unit_price     DECIMAL(10, 3) NOT NULL,
    event_time     DATETIME       NOT NULL,
    sales_mode     VARCHAR(8)     NOT NULL DEFAULT 'Periodic',
    release_hour   TINYINT UNSIGNED NOT NULL,
    released       TINYINT(1)     NOT NULL DEFAULT 0,
    released_at    DATETIME(3)    NULL,
    CONSTRAINT pk_periodic_sales PRIMARY KEY (staging_id),
    CONSTRAINT ck_periodic_mode  CHECK (sales_mode = 'Periodic'),
    CONSTRAINT ck_periodic_hour  CHECK (release_hour BETWEEN 0 AND 47),
    CONSTRAINT ck_periodic_flag  CHECK (released IN (0, 1))
) ENGINE = InnoDB;

CREATE INDEX ix_periodic_release ON periodic_sales_data (release_hour, released);

-- Shed table (Section 4.3 / 5.4.3): periodic rows moved to disk when MESHJOIN
-- cannot cope (peak mode only). Rows are marked recovered, never deleted, so
-- shedding and recovery are recorded separately.
CREATE TABLE shed_table (
    shed_id          BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    source_record_id VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    transaction_id   VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    customer_id      VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    product_id       VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    quantity         INT UNSIGNED   NOT NULL,
    unit_price       DECIMAL(10, 3) NOT NULL,
    event_time       DATETIME       NOT NULL,
    sales_mode       VARCHAR(8)     NOT NULL,
    processing_mode  VARCHAR(14)    NOT NULL,
    shed_time        DATETIME(3)    NOT NULL,
    shed_mode        VARCHAR(8)     NOT NULL,
    recovered        TINYINT(1)     NOT NULL DEFAULT 0,
    recovered_time   DATETIME(3)    NULL,
    CONSTRAINT pk_shed PRIMARY KEY (shed_id),
    CONSTRAINT uq_shed_source_record UNIQUE (source_record_id),
    CONSTRAINT ck_shed_sales_mode CHECK (sales_mode = 'Periodic'),
    CONSTRAINT ck_shed_processing CHECK (processing_mode = 'PERIODIC'),
    CONSTRAINT ck_shed_mode       CHECK (shed_mode IN ('peak', 'non-peak')),
    CONSTRAINT ck_shed_recovered  CHECK (recovered IN (0, 1))
) ENGINE = InnoDB;

CREATE INDEX ix_shed_pending ON shed_table (recovered, shed_id);

-- End of create_dw.sql
