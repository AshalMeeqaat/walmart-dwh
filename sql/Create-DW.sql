-- ============================================================
-- Create-DW.sql
-- Walmart Near-Real-Time Data Warehouse — Star Schema
-- Course: DS3003 & DS3004 | Data Warehousing & Business Intelligence
-- Author: Ash Al Meeqaat | 23i-2586
-- ============================================================

-- Drop existing database and recreate cleanly
DROP DATABASE IF EXISTS dwh_project;
CREATE DATABASE dwh_project;
USE dwh_project;

-- ============================================================
-- DROP TABLES (in dependency order)
-- ============================================================
DROP TABLE IF EXISTS fact_sales;
DROP TABLE IF EXISTS dim_date;
DROP TABLE IF EXISTS dim_supplier;
DROP TABLE IF EXISTS dim_store;
DROP TABLE IF EXISTS dim_product;
DROP TABLE IF EXISTS dim_customer;

-- ============================================================
-- DIMENSION TABLES
-- ============================================================

CREATE TABLE dim_customer (
    Customer_ID                INT PRIMARY KEY,
    Gender                     VARCHAR(10),
    Age_Group                  VARCHAR(20),
    Occupation                 VARCHAR(50),
    City_Category              VARCHAR(5),
    Stay_In_Current_City_Years VARCHAR(5),
    Marital_Status             TINYINT
);

CREATE TABLE dim_product (
    Product_ID        VARCHAR(20) PRIMARY KEY,
    Product_Category  VARCHAR(50),
    Price             DECIMAL(10,2),
    SupplierID        INT
);

CREATE TABLE dim_store (
    StoreID    INT PRIMARY KEY,
    StoreName  VARCHAR(100)
);

CREATE TABLE dim_supplier (
    SupplierID    INT PRIMARY KEY,
    SupplierName  VARCHAR(100)
);

CREATE TABLE dim_date (
    Date_ID     INT AUTO_INCREMENT PRIMARY KEY,
    Full_Date   DATE,
    Day         INT,
    Month       INT,
    Month_Name  VARCHAR(20),
    Quarter     INT,
    Year        INT,
    WeekType    VARCHAR(10)   -- 'Weekday' or 'Weekend'
);

-- ============================================================
-- FACT TABLE
-- ============================================================

CREATE TABLE fact_sales (
    Sales_ID     INT AUTO_INCREMENT PRIMARY KEY,
    Order_ID     BIGINT,
    Customer_ID  INT,
    Product_ID   VARCHAR(20),
    StoreID      INT,
    SupplierID   INT,
    Date_ID      INT,
    Quantity     INT,
    Price        DECIMAL(10,2),
    Total_Sales  DECIMAL(15,2),

    CONSTRAINT fk_customer  FOREIGN KEY (Customer_ID) REFERENCES dim_customer(Customer_ID),
    CONSTRAINT fk_product   FOREIGN KEY (Product_ID)  REFERENCES dim_product(Product_ID),
    CONSTRAINT fk_store     FOREIGN KEY (StoreID)     REFERENCES dim_store(StoreID),
    CONSTRAINT fk_supplier  FOREIGN KEY (SupplierID)  REFERENCES dim_supplier(SupplierID),
    CONSTRAINT fk_date      FOREIGN KEY (Date_ID)     REFERENCES dim_date(Date_ID)
);

-- ============================================================
-- MASTER TABLE (denormalized — used for OLAP queries)
-- Populated by the HYBRIDJOIN Python ETL pipeline
-- ============================================================

CREATE TABLE IF NOT EXISTS master_table_sale (
    Sales_ID                   INT AUTO_INCREMENT PRIMARY KEY,
    Order_ID                   BIGINT,
    Customer_ID                VARCHAR(50),
    Gender                     VARCHAR(10),
    Age_Group                  VARCHAR(20),
    Occupation                 VARCHAR(50),
    City_Category              VARCHAR(10),
    Stay_In_Current_City_Years VARCHAR(10),
    Marital_Status             INT,
    Product_ID                 VARCHAR(50),
    Product_Category           VARCHAR(100),
    Price                      DECIMAL(10,2),
    StoreID                    INT,
    StoreName                  VARCHAR(100),
    SupplierID                 INT,
    SupplierName               VARCHAR(100),
    Txn_Date                   DATE,
    Quantity                   INT,
    Total_Sales                DECIMAL(15,2)
);
