-- ============================================================
-- Queries-DW.sql
-- Walmart DW — OLAP Analysis Queries (Q1–Q20)
-- Course: DS3003 & DS3004 | Data Warehousing & Business Intelligence
-- Author: Ash Al Meeqaat | 23i-2586
-- ============================================================

USE dwh_project;

-- ============================================================
-- Q1: Top Revenue-Generating Products on Weekdays and Weekends
--     with Monthly Drill-Down
-- ============================================================
SELECT 
    MONTH(Txn_Date) AS Month,
    CASE WHEN DAYOFWEEK(Txn_Date) IN (1,7) THEN 'Weekend' ELSE 'Weekday' END AS Day_Type,
    Product_ID,
    Product_Category,
    SUM(Total_Sales) AS Revenue
FROM master_table_sale
WHERE YEAR(Txn_Date) = 2025
GROUP BY Month, Day_Type, Product_ID, Product_Category
ORDER BY Month, Day_Type, Revenue DESC
LIMIT 5;


-- ============================================================
-- Q2: Customer Demographics by Purchase Amount with City Category Breakdown
-- ============================================================
SELECT 
    Gender,
    Age_Group,
    City_Category,
    SUM(Total_Sales) AS Total_Purchase
FROM master_table_sale
GROUP BY Gender, Age_Group, City_Category
ORDER BY Total_Purchase DESC;


-- ============================================================
-- Q3: Product Category Sales by Occupation
-- ============================================================
SELECT 
    Occupation,
    Product_Category,
    SUM(Total_Sales) AS Total_Sales
FROM master_table_sale
GROUP BY Occupation, Product_Category
ORDER BY Occupation, Total_Sales DESC;


-- ============================================================
-- Q4: Total Purchases by Gender and Age Group with Quarterly Trend
-- ============================================================
SELECT 
    Gender,
    Age_Group,
    QUARTER(Txn_Date) AS Quarter,
    SUM(Total_Sales) AS Total_Purchases
FROM master_table_sale
WHERE YEAR(Txn_Date) = 2025
GROUP BY Gender, Age_Group, Quarter
ORDER BY Gender, Age_Group, Quarter;


-- ============================================================
-- Q5: Top Occupations by Product Category Sales (Top 5 per Category)
-- ============================================================
SELECT t1.Product_Category, t1.Occupation, t1.Revenue
FROM (
    SELECT Product_Category, Occupation, SUM(Total_Sales) AS Revenue
    FROM master_table_sale
    GROUP BY Product_Category, Occupation
) t1
WHERE (
    SELECT COUNT(*) 
    FROM (
        SELECT Product_Category, Occupation, SUM(Total_Sales) AS Revenue
        FROM master_table_sale
        GROUP BY Product_Category, Occupation
    ) t2
    WHERE t2.Product_Category = t1.Product_Category 
      AND t2.Revenue > t1.Revenue
) < 5
ORDER BY Product_Category, Revenue DESC;


-- ============================================================
-- Q6: City Category Performance by Marital Status with Monthly Breakdown
--     (Last 6 months)
-- ============================================================
SELECT 
    City_Category,
    Marital_Status,
    MONTH(Txn_Date) AS Month,
    SUM(Total_Sales) AS Total_Purchases
FROM master_table_sale
WHERE Txn_Date >= DATE_SUB(CURDATE(), INTERVAL 6 MONTH)
GROUP BY City_Category, Marital_Status, Month
ORDER BY City_Category, Marital_Status, Month;


-- ============================================================
-- Q7: Average Purchase Amount by Stay Duration and Gender
-- ============================================================
SELECT 
    Stay_In_Current_City_Years,
    Gender,
    AVG(Total_Sales) AS Avg_Purchase
FROM master_table_sale
GROUP BY Stay_In_Current_City_Years, Gender
ORDER BY Stay_In_Current_City_Years, Gender;


-- ============================================================
-- Q8: Top 5 Revenue-Generating Cities by Product Category
-- ============================================================
SELECT t1.Product_Category, t1.City_Category, t1.Revenue
FROM (
    SELECT Product_Category, City_Category, SUM(Total_Sales) AS Revenue
    FROM master_table_sale
    GROUP BY Product_Category, City_Category
) t1
WHERE (
    SELECT COUNT(*) 
    FROM (
        SELECT Product_Category, City_Category, SUM(Total_Sales) AS Revenue
        FROM master_table_sale
        GROUP BY Product_Category, City_Category
    ) t2
    WHERE t2.Product_Category = t1.Product_Category 
      AND t2.Revenue > t1.Revenue
) < 5
ORDER BY t1.Product_Category, t1.Revenue DESC;


-- ============================================================
-- Q9: Monthly Sales Growth by Product Category
-- ============================================================
WITH MonthlySales AS (
    SELECT 
        Product_Category,
        YEAR(Txn_Date)  AS Year,
        MONTH(Txn_Date) AS Month,
        SUM(Total_Sales) AS Revenue
    FROM master_table_sale
    WHERE YEAR(Txn_Date) = 2025
    GROUP BY Product_Category, Year, Month
)
SELECT 
    Product_Category,
    Month,
    Revenue,
    LAG(Revenue) OVER (PARTITION BY Product_Category ORDER BY Month) AS Prev_Month_Revenue,
    ROUND(
        (Revenue - LAG(Revenue) OVER (PARTITION BY Product_Category ORDER BY Month))
        / LAG(Revenue) OVER (PARTITION BY Product_Category ORDER BY Month) * 100,
        2
    ) AS MoM_Growth_Percentage
FROM MonthlySales;


-- ============================================================
-- Q10: Weekend vs. Weekday Sales by Age Group
-- ============================================================
SELECT 
    Age_Group,
    CASE WHEN DAYOFWEEK(Txn_Date) IN (1,7) THEN 'Weekend' ELSE 'Weekday' END AS Day_Type,
    SUM(Total_Sales) AS Total_Sales
FROM master_table_sale
WHERE YEAR(Txn_Date) = 2025
GROUP BY Age_Group, Day_Type
ORDER BY Age_Group, Day_Type;


-- ============================================================
-- Q11: Top Revenue-Generating Products on Weekdays and Weekends
--      with Monthly Drill-Down (Top 5 per Month+Day_Type)
-- ============================================================
SELECT t1.Month, t1.Day_Type, t1.Product_ID, t1.Product_Category, t1.Revenue
FROM (
    SELECT 
        MONTH(Txn_Date) AS Month,
        CASE WHEN DAYOFWEEK(Txn_Date) IN (1,7) THEN 'Weekend' ELSE 'Weekday' END AS Day_Type,
        Product_ID,
        Product_Category,
        SUM(Total_Sales) AS Revenue
    FROM master_table_sale
    WHERE YEAR(Txn_Date) = 2025
    GROUP BY Month, Day_Type, Product_ID, Product_Category
) t1
WHERE (
    SELECT COUNT(*)
    FROM (
        SELECT 
            MONTH(Txn_Date) AS Month,
            CASE WHEN DAYOFWEEK(Txn_Date) IN (1,7) THEN 'Weekend' ELSE 'Weekday' END AS Day_Type,
            Product_ID,
            SUM(Total_Sales) AS Revenue
        FROM master_table_sale
        WHERE YEAR(Txn_Date) = 2025
        GROUP BY Month, Day_Type, Product_ID
    ) t2
    WHERE t2.Month = t1.Month 
      AND t2.Day_Type = t1.Day_Type
      AND t2.Revenue > t1.Revenue
) < 5
ORDER BY t1.Month, t1.Day_Type, t1.Revenue DESC;


-- ============================================================
-- Q12: Trend Analysis of Store Revenue Growth Rate Quarterly for 2017
-- ============================================================
SELECT 
    StoreID,
    StoreName,
    Quarter,
    Revenue,
    ROUND((Revenue - Prev_Quarter_Revenue) / Prev_Quarter_Revenue * 100, 2) AS Growth_Percentage
FROM (
    SELECT 
        StoreID,
        StoreName,
        QUARTER(Txn_Date) AS Quarter,
        SUM(Total_Sales) AS Revenue,
        @prev         := IF(@store = StoreID, @curr, 0) AS Prev_Quarter_Revenue,
        @store        := StoreID,
        @curr         := SUM(Total_Sales)
    FROM master_table_sale
    CROSS JOIN (SELECT @prev := 0, @store := 0, @curr := 0) vars
    WHERE YEAR(Txn_Date) = 2017
    GROUP BY StoreID, StoreName, Quarter
    ORDER BY StoreID, Quarter
) t;


-- ============================================================
-- Q13: Detailed Supplier Sales Contribution by Store and Product
-- ============================================================
SELECT 
    StoreName,
    SupplierName,
    Product_ID,
    Product_Category,
    SUM(Total_Sales) AS Total_Sales
FROM master_table_sale
GROUP BY StoreName, SupplierName, Product_ID, Product_Category
ORDER BY StoreName, SupplierName, Total_Sales DESC;


-- ============================================================
-- Q14: Seasonal Analysis of Product Sales Using Dynamic Drill-Down
-- ============================================================
SELECT 
    Product_ID,
    Product_Category,
    CASE 
        WHEN MONTH(Txn_Date) IN (3,4,5)   THEN 'Spring'
        WHEN MONTH(Txn_Date) IN (6,7,8)   THEN 'Summer'
        WHEN MONTH(Txn_Date) IN (9,10,11) THEN 'Fall'
        ELSE 'Winter'
    END AS Season,
    SUM(Total_Sales) AS Revenue
FROM master_table_sale
GROUP BY Product_ID, Product_Category, Season
ORDER BY Product_ID, Season;


-- ============================================================
-- Q15: Store-Wise and Supplier-Wise Monthly Revenue Volatility
-- ============================================================
SELECT 
    StoreName,
    SupplierName,
    Month,
    Revenue,
    ROUND((Revenue - Prev_Month_Revenue) / Prev_Month_Revenue * 100, 2) AS Month_Over_Month_Change
FROM (
    SELECT 
        StoreName,
        SupplierName,
        MONTH(Txn_Date) AS Month,
        SUM(Total_Sales) AS Revenue,
        @prev          := IF(@store_supplier = CONCAT(StoreName, '-', SupplierName), @curr, 0) AS Prev_Month_Revenue,
        @store_supplier := CONCAT(StoreName, '-', SupplierName),
        @curr          := SUM(Total_Sales)
    FROM master_table_sale
    CROSS JOIN (SELECT @prev := 0, @curr := 0, @store_supplier := '') vars
    GROUP BY StoreName, SupplierName, Month
    ORDER BY StoreName, SupplierName, Month
) t;


-- ============================================================
-- Q16: Top 5 Products Purchased Together (Product Affinity Analysis)
-- ============================================================
SELECT 
    t1.Product_ID AS Product1,
    t2.Product_ID AS Product2,
    COUNT(*) AS Frequency
FROM master_table_sale t1
JOIN master_table_sale t2
    ON t1.Order_ID = t2.Order_ID
    AND t1.Product_ID < t2.Product_ID
GROUP BY t1.Product_ID, t2.Product_ID
ORDER BY Frequency DESC
LIMIT 5;


-- ============================================================
-- Q17: Yearly Revenue Trends by Store, Supplier, and Product with ROLLUP
-- ============================================================
SELECT 
    StoreName,
    SupplierName,
    Product_ID,
    SUM(Total_Sales) AS Revenue
FROM master_table_sale
WHERE YEAR(Txn_Date) = 2025
GROUP BY StoreName, SupplierName, Product_ID WITH ROLLUP
ORDER BY StoreName, SupplierName, Product_ID;


-- ============================================================
-- Q18: Revenue and Volume-Based Sales Analysis for H1 and H2
-- ============================================================
SELECT 
    Product_ID,
    Product_Category,
    SUM(CASE WHEN MONTH(Txn_Date) BETWEEN 1 AND 6  THEN Total_Sales ELSE 0 END) AS H1_Revenue,
    SUM(CASE WHEN MONTH(Txn_Date) BETWEEN 7 AND 12 THEN Total_Sales ELSE 0 END) AS H2_Revenue,
    SUM(CASE WHEN MONTH(Txn_Date) BETWEEN 1 AND 6  THEN Quantity    ELSE 0 END) AS H1_Quantity,
    SUM(CASE WHEN MONTH(Txn_Date) BETWEEN 7 AND 12 THEN Quantity    ELSE 0 END) AS H2_Quantity,
    SUM(Total_Sales) AS Yearly_Revenue,
    SUM(Quantity)    AS Yearly_Quantity
FROM master_table_sale
WHERE YEAR(Txn_Date) = 2025
GROUP BY Product_ID, Product_Category
ORDER BY Yearly_Revenue DESC;


-- ============================================================
-- Q19: High Revenue Spikes in Product Sales — Outlier Detection
-- ============================================================
SELECT 
    Product_ID,
    Txn_Date,
    Total_Sales,
    Daily_Avg,
    CASE WHEN Total_Sales > 2 * Daily_Avg THEN 'Spike' ELSE 'Normal' END AS Flag
FROM (
    SELECT 
        Product_ID,
        Txn_Date,
        SUM(Total_Sales) AS Total_Sales,
        (SELECT AVG(Total_Sales) FROM master_table_sale WHERE Product_ID = t.Product_ID) AS Daily_Avg
    FROM master_table_sale t
    GROUP BY Product_ID, Txn_Date
) t
WHERE Total_Sales > 2 * Daily_Avg
ORDER BY Product_ID, Txn_Date;


-- ============================================================
-- Q20: Materialized View — STORE_QUARTERLY_SALES
-- ============================================================
CREATE OR REPLACE VIEW STORE_QUARTERLY_SALES AS
SELECT 
    StoreName,
    QUARTER(Txn_Date) AS Quarter,
    SUM(Total_Sales)  AS Total_Quarterly_Sales
FROM master_table_sale
GROUP BY StoreName, Quarter
ORDER BY StoreName, Quarter;

-- Query the view
SELECT * FROM STORE_QUARTERLY_SALES;
