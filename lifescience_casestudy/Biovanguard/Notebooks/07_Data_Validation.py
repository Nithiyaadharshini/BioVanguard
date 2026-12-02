# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Data Validation — Title
# MAGIC %md
# MAGIC # BioVanguard Therapeutics — Data Validation (Step 7)
# MAGIC
# MAGIC Runs end-to-end data quality checks across bronze, silver, and gold: table inventory, duplicate business keys, net sales reconciliation, orphan dimension keys, SCD2 version integrity, and source completeness.
# MAGIC
# MAGIC **Inputs:** all `lifescience_casestudy.bronze/silver/gold` tables  
# MAGIC **Outputs:** validation results (expected: all checks clean)

# COMMAND ----------

# DBTITLE 1,Table inventory header
# MAGIC %md
# MAGIC ## 1. Layer Table Inventory
# MAGIC
# MAGIC Row counts for every table across the three layers.

# COMMAND ----------

# DBTITLE 1,Layer table inventory
table_inventory = [
    "lifescience_casestudy.bronze.src_calendar",
    "lifescience_casestudy.bronze.src_hcp",
    "lifescience_casestudy.bronze.src_hco",
    "lifescience_casestudy.bronze.src_product",
    "lifescience_casestudy.bronze.src_sales_rep",
    "lifescience_casestudy.bronze.src_daily_prescriptions",
    "lifescience_casestudy.silver.slv_calendar",
    "lifescience_casestudy.silver.slv_hcp",
    "lifescience_casestudy.silver.slv_hco",
    "lifescience_casestudy.silver.slv_product",
    "lifescience_casestudy.silver.slv_sales_rep",
    "lifescience_casestudy.silver.slv_daily_prescriptions",
    "lifescience_casestudy.gold.dim_date",
    "lifescience_casestudy.gold.dim_hcp",
    "lifescience_casestudy.gold.dim_hco",
    "lifescience_casestudy.gold.dim_product",
    "lifescience_casestudy.gold.dim_sales_rep",
    "lifescience_casestudy.gold.fact_daily_commercial_sales",
]

for table_name in table_inventory:
    print(
        table_name,
        spark.table(table_name).count()
    )

# COMMAND ----------

# DBTITLE 1,Duplicate key check header
# MAGIC %md
# MAGIC ## 2. Duplicate Fact Business Key Check
# MAGIC
# MAGIC `Fact_Business_Key` must be unique — any duplicate would violate the MERGE join condition.

# COMMAND ----------

# DBTITLE 1,Duplicate fact business key check
# MAGIC %sql
# MAGIC SELECT
# MAGIC     Fact_Business_Key,
# MAGIC     COUNT(*) AS Row_Count
# MAGIC FROM lifescience_casestudy.gold.fact_daily_commercial_sales
# MAGIC GROUP BY Fact_Business_Key
# MAGIC HAVING COUNT(*) > 1;

# COMMAND ----------

# DBTITLE 1,Net sales check header
# MAGIC %md
# MAGIC ## 3. Net Sales Reconciliation Check
# MAGIC
# MAGIC `Net_Sales_Amount` must equal `Gross_Sales_Amount − Rebate_Amount` (± $0.01).

# COMMAND ----------

# DBTITLE 1,Net sales reconciliation check
# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM lifescience_casestudy.gold.fact_daily_commercial_sales
# MAGIC WHERE ABS(
# MAGIC     Net_Sales_Amount
# MAGIC     - (Gross_Sales_Amount - Rebate_Amount)
# MAGIC ) > 0.01;

# COMMAND ----------

# DBTITLE 1,Orphan keys header
# MAGIC %md
# MAGIC ## 4. Orphan Dimension Key Checks
# MAGIC
# MAGIC Every fact key must resolve to a row in its dimension — all counts must be zero.

# COMMAND ----------

# DBTITLE 1,Orphan dimension key checks
# MAGIC %sql
# MAGIC SELECT 'date' AS Dimension, COUNT(*) AS Orphan_Fact_Keys
# MAGIC FROM lifescience_casestudy.gold.fact_daily_commercial_sales f
# MAGIC LEFT ANTI JOIN lifescience_casestudy.gold.dim_date d
# MAGIC     ON f.Date_Key = d.Date_Key
# MAGIC UNION ALL
# MAGIC SELECT 'hcp', COUNT(*)
# MAGIC FROM lifescience_casestudy.gold.fact_daily_commercial_sales f
# MAGIC LEFT ANTI JOIN lifescience_casestudy.gold.dim_hcp h
# MAGIC     ON f.HCP_Key = h.HCP_Key
# MAGIC UNION ALL
# MAGIC SELECT 'hco', COUNT(*)
# MAGIC FROM lifescience_casestudy.gold.fact_daily_commercial_sales f
# MAGIC LEFT ANTI JOIN lifescience_casestudy.gold.dim_hco o
# MAGIC     ON f.HCO_Key = o.HCO_Key
# MAGIC UNION ALL
# MAGIC SELECT 'product', COUNT(*)
# MAGIC FROM lifescience_casestudy.gold.fact_daily_commercial_sales f
# MAGIC LEFT ANTI JOIN lifescience_casestudy.gold.dim_product p
# MAGIC     ON f.Product_Key = p.Product_Key
# MAGIC UNION ALL
# MAGIC SELECT 'sales_rep', COUNT(*)
# MAGIC FROM lifescience_casestudy.gold.fact_daily_commercial_sales f
# MAGIC LEFT ANTI JOIN lifescience_casestudy.gold.dim_sales_rep r
# MAGIC     ON f.Rep_Key = r.Rep_Key;

# COMMAND ----------

# DBTITLE 1,SCD2 tests header
# MAGIC %md
# MAGIC ## 5. SCD2 Tests — dim_sales_rep (SCD2_TEST_CASES / SCD2_TESTS)
# MAGIC
# MAGIC The five SCD2 test cases from the testing document, as SQL: active-record count vs distinct employees, latest source version loaded as current, source-to-target sync of active rows, one active record per employee, and terminal end-date integrity.

# COMMAND ----------

# DBTITLE 1,SCD2 tests — dim_sales_rep
# MAGIC %sql
# MAGIC -- SCD2 Tests — dim_sales_rep (SCD2_TEST_CASES / SCD2_TESTS)
# MAGIC -- The five SCD2 test cases from the testing document, adapted to this
# MAGIC -- project: active (current) versions carry the terminal end date 9999-12-31.
# MAGIC SELECT
# MAGIC     'SCD2_Test_Case_1' AS Test_Case_ID,
# MAGIC     'Active records = distinct employees' AS Check_Description,
# MAGIC     CONCAT(CAST(SUM(CASE WHEN Is_Current_Flag = 'Y' THEN 1 ELSE 0 END) AS STRING),
# MAGIC            ' / ', CAST(COUNT(DISTINCT Rep_Employee_ID) AS STRING)) AS Result,
# MAGIC     CASE WHEN SUM(CASE WHEN Is_Current_Flag = 'Y' THEN 1 ELSE 0 END)
# MAGIC               = COUNT(DISTINCT Rep_Employee_ID) THEN 'PASS' ELSE 'FAIL' END AS Pass_Fail
# MAGIC FROM lifescience_casestudy.gold.dim_sales_rep
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'SCD2_Test_Case_2',
# MAGIC     'Current dim Effective_Start_Date = latest source effective_date',
# MAGIC     CAST(COUNT(*) AS STRING),
# MAGIC     CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END
# MAGIC FROM (
# MAGIC     SELECT s.rep_emp_id
# MAGIC     FROM (
# MAGIC         SELECT rep_emp_id, MAX(CAST(effective_date AS DATE)) AS max_eff
# MAGIC         FROM lifescience_casestudy.silver.slv_sales_rep
# MAGIC         GROUP BY rep_emp_id
# MAGIC     ) s
# MAGIC     LEFT JOIN lifescience_casestudy.gold.dim_sales_rep t
# MAGIC         ON t.Rep_Employee_ID = s.rep_emp_id AND t.Is_Current_Flag = 'Y'
# MAGIC     WHERE t.Rep_Employee_ID IS NULL
# MAGIC        OR t.Effective_Start_Date <> s.max_eff
# MAGIC )
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'SCD2_Test_Case_3',
# MAGIC     'Latest source values reflected in target (active rows)',
# MAGIC     CAST(COUNT(*) AS STRING),
# MAGIC     CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END
# MAGIC FROM (
# MAGIC     SELECT s.rep_emp_id
# MAGIC     FROM lifescience_casestudy.silver.slv_sales_rep s
# MAGIC     JOIN lifescience_casestudy.gold.dim_sales_rep t
# MAGIC         ON s.rep_emp_id = t.Rep_Employee_ID
# MAGIC        AND s.effective_date = t.Effective_Start_Date
# MAGIC     WHERE t.Is_Current_Flag = 'Y'
# MAGIC       AND (NOT (s.territory_code <=> t.Territory_Code)
# MAGIC         OR NOT (s.region <=> t.Region))
# MAGIC )
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'SCD2_Test_Case_4',
# MAGIC     'One active record per employee',
# MAGIC     CAST(COUNT(*) AS STRING),
# MAGIC     CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END
# MAGIC FROM (
# MAGIC     SELECT Rep_Employee_ID
# MAGIC     FROM lifescience_casestudy.gold.dim_sales_rep
# MAGIC     WHERE Is_Current_Flag = 'Y'
# MAGIC     GROUP BY Rep_Employee_ID
# MAGIC     HAVING COUNT(*) > 1
# MAGIC )
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'SCD2_Test_Case_5',
# MAGIC     'Active records carry only the terminal end date (9999-12-31)',
# MAGIC     CAST(COUNT(*) AS STRING),
# MAGIC     CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END
# MAGIC FROM lifescience_casestudy.gold.dim_sales_rep
# MAGIC WHERE Is_Current_Flag = 'Y'
# MAGIC   AND (Effective_End_Date IS NULL OR Effective_End_Date <> DATE'9999-12-31')

# COMMAND ----------

# DBTITLE 1,RCT header
# MAGIC %md
# MAGIC ## 6. RCT — Row Count Test (Source → Silver)
# MAGIC
# MAGIC Every silver load must carry exactly the source row count. Result set grouped by load (`RCT_SRC_TGT` / `RCT_SRC_TGT_RESULT_SET`).

# COMMAND ----------

# DBTITLE 1,RCT row count test (RCT1 + RCT2, SQL)
# MAGIC %sql
# MAGIC -- RCT — Row Count Test, source vs silver (RCT_SRC_TGT)
# MAGIC -- SRC_TGT_RCT1: total record counts. SRC_TGT_RCT2: counts per group.
# MAGIC SELECT Load_Name, Test_Case_ID, Group_Value, Source_Count, Target_Count,
# MAGIC        Target_Count - Source_Count AS Difference,
# MAGIC        CASE WHEN Source_Count = Target_Count THEN 'PASS' ELSE 'FAIL' END AS Pass_Fail
# MAGIC FROM (
# MAGIC     SELECT 'Calendar' AS Load_Name, 'SRC_TGT_RCT1' AS Test_Case_ID, 'ALL' AS Group_Value,
# MAGIC            (SELECT COUNT(*) FROM lifescience_casestudy.bronze.src_calendar) AS Source_Count,
# MAGIC            (SELECT COUNT(*) FROM lifescience_casestudy.silver.slv_calendar) AS Target_Count
# MAGIC     UNION ALL
# MAGIC     SELECT 'HCP', 'SRC_TGT_RCT1', 'ALL',
# MAGIC            (SELECT COUNT(*) FROM lifescience_casestudy.bronze.src_hcp),
# MAGIC            (SELECT COUNT(*) FROM lifescience_casestudy.silver.slv_hcp)
# MAGIC     UNION ALL
# MAGIC     SELECT 'HCO', 'SRC_TGT_RCT1', 'ALL',
# MAGIC            (SELECT COUNT(*) FROM lifescience_casestudy.bronze.src_hco),
# MAGIC            (SELECT COUNT(*) FROM lifescience_casestudy.silver.slv_hco)
# MAGIC     UNION ALL
# MAGIC     SELECT 'Product', 'SRC_TGT_RCT1', 'ALL',
# MAGIC            (SELECT COUNT(*) FROM lifescience_casestudy.bronze.src_product),
# MAGIC            (SELECT COUNT(*) FROM lifescience_casestudy.silver.slv_product)
# MAGIC     UNION ALL
# MAGIC     SELECT 'Sales Rep', 'SRC_TGT_RCT1', 'ALL',
# MAGIC            (SELECT COUNT(*) FROM lifescience_casestudy.bronze.src_sales_rep),
# MAGIC            (SELECT COUNT(*) FROM lifescience_casestudy.silver.slv_sales_rep)
# MAGIC     UNION ALL
# MAGIC     SELECT 'Daily Prescriptions', 'SRC_TGT_RCT1', 'ALL',
# MAGIC            (SELECT COUNT(*) FROM lifescience_casestudy.bronze.src_daily_prescriptions),
# MAGIC            (SELECT COUNT(*) FROM lifescience_casestudy.silver.slv_daily_prescriptions)
# MAGIC     UNION ALL
# MAGIC     SELECT 'Calendar', 'SRC_TGT_RCT2', CAST(COALESCE(s.g, t.g) AS STRING), NVL(s.c, 0), NVL(t.c, 0)
# MAGIC     FROM (SELECT CAST(month_number AS INT) AS g, COUNT(*) AS c
# MAGIC           FROM lifescience_casestudy.bronze.src_calendar GROUP BY 1) s
# MAGIC     FULL OUTER JOIN (SELECT month_number AS g, COUNT(*) AS c
# MAGIC           FROM lifescience_casestudy.silver.slv_calendar GROUP BY 1) t ON s.g = t.g
# MAGIC     UNION ALL
# MAGIC     SELECT 'HCP', 'SRC_TGT_RCT2', COALESCE(s.g, t.g), NVL(s.c, 0), NVL(t.c, 0)
# MAGIC     FROM (SELECT specialty AS g, COUNT(*) AS c
# MAGIC           FROM lifescience_casestudy.bronze.src_hcp GROUP BY 1) s
# MAGIC     FULL OUTER JOIN (SELECT specialty AS g, COUNT(*) AS c
# MAGIC           FROM lifescience_casestudy.silver.slv_hcp GROUP BY 1) t ON s.g = t.g
# MAGIC     UNION ALL
# MAGIC     SELECT 'HCO', 'SRC_TGT_RCT2', COALESCE(s.g, t.g), NVL(s.c, 0), NVL(t.c, 0)
# MAGIC     FROM (SELECT facility_type AS g, COUNT(*) AS c
# MAGIC           FROM lifescience_casestudy.bronze.src_hco GROUP BY 1) s
# MAGIC     FULL OUTER JOIN (SELECT facility_type AS g, COUNT(*) AS c
# MAGIC           FROM lifescience_casestudy.silver.slv_hco GROUP BY 1) t ON s.g = t.g
# MAGIC     UNION ALL
# MAGIC     SELECT 'Product', 'SRC_TGT_RCT2', COALESCE(s.g, t.g), NVL(s.c, 0), NVL(t.c, 0)
# MAGIC     FROM (SELECT brand_name AS g, COUNT(*) AS c
# MAGIC           FROM lifescience_casestudy.bronze.src_product GROUP BY 1) s
# MAGIC     FULL OUTER JOIN (SELECT brand_name AS g, COUNT(*) AS c
# MAGIC           FROM lifescience_casestudy.silver.slv_product GROUP BY 1) t ON s.g = t.g
# MAGIC     UNION ALL
# MAGIC     SELECT 'Sales Rep', 'SRC_TGT_RCT2', COALESCE(s.g, t.g), NVL(s.c, 0), NVL(t.c, 0)
# MAGIC     FROM (SELECT region AS g, COUNT(*) AS c
# MAGIC           FROM lifescience_casestudy.bronze.src_sales_rep GROUP BY 1) s
# MAGIC     FULL OUTER JOIN (SELECT region AS g, COUNT(*) AS c
# MAGIC           FROM lifescience_casestudy.silver.slv_sales_rep GROUP BY 1) t ON s.g = t.g
# MAGIC     UNION ALL
# MAGIC     SELECT 'Daily Prescriptions', 'SRC_TGT_RCT2', COALESCE(s.g, t.g), NVL(s.c, 0), NVL(t.c, 0)
# MAGIC     FROM (SELECT channel AS g, COUNT(*) AS c
# MAGIC           FROM lifescience_casestudy.bronze.src_daily_prescriptions GROUP BY 1) s
# MAGIC     FULL OUTER JOIN (SELECT channel AS g, COUNT(*) AS c
# MAGIC           FROM lifescience_casestudy.silver.slv_daily_prescriptions GROUP BY 1) t ON s.g = t.g
# MAGIC )
# MAGIC ORDER BY Test_Case_ID, Load_Name, Group_Value

# COMMAND ----------

# DBTITLE 1,RRC header
# MAGIC %md
# MAGIC ## 7. RRC — Random Record Check (Source → Silver)
# MAGIC
# MAGIC Five random records per load are re-verified column-by-column in silver (`RRC_SRC_TGT` / `RRC_SRC_TGT_RESULT_SET`).

# COMMAND ----------

# DBTITLE 1,RRC random record check (SQL)
# MAGIC %sql
# MAGIC -- RRC — Random Record Check, source vs silver (RRC_SRC_TGT)
# MAGIC -- Top-5 records per load (ordered by key, as in the testing document),
# MAGIC -- re-verified column-by-column in silver.
# MAGIC SELECT Load_Name, Records_Sampled, Matched, Records_Sampled - Matched AS Mismatched,
# MAGIC        CASE WHEN Matched = Records_Sampled THEN 'PASS' ELSE 'FAIL' END AS Pass_Fail
# MAGIC FROM (
# MAGIC     SELECT 'Calendar' AS Load_Name, COUNT(*) AS Records_Sampled,
# MAGIC            SUM(CASE WHEN t.day_of_week <=> CAST(s.day_of_week AS INT)
# MAGIC                       AND t.day_name <=> s.day_name
# MAGIC                       AND t.month_number <=> CAST(s.month_number AS INT)
# MAGIC                       AND t.month_name <=> s.month_name
# MAGIC                       AND t.quarter <=> s.quarter
# MAGIC                       AND t.year <=> CAST(s.year AS INT)
# MAGIC                       AND t.is_weekend <=> s.is_weekend
# MAGIC                    THEN 1 ELSE 0 END) AS Matched
# MAGIC     FROM (SELECT * FROM lifescience_casestudy.bronze.src_calendar ORDER BY calendar_date LIMIT 5) s
# MAGIC     LEFT JOIN lifescience_casestudy.silver.slv_calendar t
# MAGIC         ON t.calendar_date = CAST(s.calendar_date AS DATE)
# MAGIC     UNION ALL
# MAGIC     SELECT 'HCP', COUNT(*),
# MAGIC            SUM(CASE WHEN t.first_name <=> s.first_name
# MAGIC                       AND t.last_name <=> s.last_name
# MAGIC                       AND t.specialty <=> s.specialty
# MAGIC                       AND t.state_license_number <=> s.state_license_number
# MAGIC                    THEN 1 ELSE 0 END)
# MAGIC     FROM (SELECT * FROM lifescience_casestudy.bronze.src_hcp ORDER BY npi_number LIMIT 5) s
# MAGIC     LEFT JOIN lifescience_casestudy.silver.slv_hcp t ON t.npi_number = s.npi_number
# MAGIC     UNION ALL
# MAGIC     SELECT 'HCO', COUNT(*),
# MAGIC            SUM(CASE WHEN t.facility_name <=> s.facility_name
# MAGIC                       AND t.facility_type <=> s.facility_type
# MAGIC                       AND t.city <=> s.city
# MAGIC                       AND t.state <=> s.state
# MAGIC                       AND t.zip_code <=> s.zip_code
# MAGIC                    THEN 1 ELSE 0 END)
# MAGIC     FROM (SELECT * FROM lifescience_casestudy.bronze.src_hco ORDER BY facility_id LIMIT 5) s
# MAGIC     LEFT JOIN lifescience_casestudy.silver.slv_hco t ON t.facility_id = s.facility_id
# MAGIC     UNION ALL
# MAGIC     SELECT 'Product', COUNT(*),
# MAGIC            SUM(CASE WHEN t.brand_name <=> s.brand_name
# MAGIC                       AND t.dosage_form <=> s.dosage_form
# MAGIC                       AND t.strength <=> s.strength
# MAGIC                       AND t.therapeutic_class <=> s.therapeutic_class
# MAGIC                       AND t.wac_price <=> CAST(s.wac_price AS DECIMAL(10,2))
# MAGIC                    THEN 1 ELSE 0 END)
# MAGIC     FROM (SELECT * FROM lifescience_casestudy.bronze.src_product ORDER BY ndc_code LIMIT 5) s
# MAGIC     LEFT JOIN lifescience_casestudy.silver.slv_product t ON t.ndc_code = s.ndc_code
# MAGIC     UNION ALL
# MAGIC     SELECT 'Sales Rep', COUNT(*),
# MAGIC            SUM(CASE WHEN t.rep_name <=> s.rep_name
# MAGIC                       AND t.territory_code <=> s.territory_code
# MAGIC                       AND t.region <=> s.region
# MAGIC                       AND t.role <=> s.role
# MAGIC                    THEN 1 ELSE 0 END)
# MAGIC     FROM (SELECT * FROM lifescience_casestudy.bronze.src_sales_rep
# MAGIC           ORDER BY rep_emp_id, effective_date LIMIT 5) s
# MAGIC     LEFT JOIN lifescience_casestudy.silver.slv_sales_rep t
# MAGIC         ON t.rep_emp_id = s.rep_emp_id
# MAGIC        AND t.effective_date = CAST(s.effective_date AS DATE)
# MAGIC     UNION ALL
# MAGIC     SELECT 'Daily Prescriptions', COUNT(*),
# MAGIC            SUM(CASE WHEN t.trx_count <=> CAST(s.trx_count AS INT)
# MAGIC                       AND t.nrx_count <=> CAST(s.nrx_count AS INT)
# MAGIC                       AND t.units_dispensed <=> CAST(s.units_dispensed AS INT)
# MAGIC                       AND t.rebate_pct <=> CAST(s.rebate_pct AS DECIMAL(10,4))
# MAGIC                    THEN 1 ELSE 0 END)
# MAGIC     FROM (SELECT * FROM lifescience_casestudy.bronze.src_daily_prescriptions
# MAGIC           ORDER BY trx_date, npi_number, facility_id, ndc_code LIMIT 5) s
# MAGIC     LEFT JOIN lifescience_casestudy.silver.slv_daily_prescriptions t
# MAGIC         ON t.trx_date = CAST(s.trx_date AS DATE)
# MAGIC        AND t.npi_number = s.npi_number
# MAGIC        AND t.facility_id = s.facility_id
# MAGIC        AND t.ndc_code = s.ndc_code
# MAGIC        AND t.rep_emp_id = s.rep_emp_id
# MAGIC        AND t.channel = s.channel
# MAGIC )

# COMMAND ----------

# DBTITLE 1,DRC header
# MAGIC %md
# MAGIC ## 8. DRC — Distinct Record Check (Source → Silver)
# MAGIC
# MAGIC Distinct business-key counts must match source-to-target, with no duplicate records introduced in silver (`DRC_SRC_TGT`).

# COMMAND ----------

# DBTITLE 1,DRC distinct record check (SQL)
# MAGIC %sql
# MAGIC -- DRC — Distinct Record Check, source vs silver (DRC_SRC_TGT)
# MAGIC -- Distinct business-key counts must match 1:1 with no duplicates in silver.
# MAGIC SELECT Load_Name, Source_Distinct_Keys, Target_Distinct_Keys, Target_Rows,
# MAGIC        Target_Distinct_Keys - Source_Distinct_Keys AS Variance,
# MAGIC        CASE WHEN Source_Distinct_Keys = Target_Distinct_Keys
# MAGIC                  AND Target_Rows = Target_Distinct_Keys
# MAGIC             THEN 'PASS' ELSE 'FAIL' END AS Pass_Fail
# MAGIC FROM (
# MAGIC     SELECT 'Calendar' AS Load_Name,
# MAGIC            (SELECT COUNT(DISTINCT CAST(calendar_date AS STRING))
# MAGIC             FROM lifescience_casestudy.bronze.src_calendar) AS Source_Distinct_Keys,
# MAGIC            (SELECT COUNT(DISTINCT CAST(calendar_date AS STRING))
# MAGIC             FROM lifescience_casestudy.silver.slv_calendar) AS Target_Distinct_Keys,
# MAGIC            (SELECT COUNT(*) FROM lifescience_casestudy.silver.slv_calendar) AS Target_Rows
# MAGIC     UNION ALL
# MAGIC     SELECT 'HCP',
# MAGIC            (SELECT COUNT(DISTINCT npi_number) FROM lifescience_casestudy.bronze.src_hcp),
# MAGIC            (SELECT COUNT(DISTINCT npi_number) FROM lifescience_casestudy.silver.slv_hcp),
# MAGIC            (SELECT COUNT(*) FROM lifescience_casestudy.silver.slv_hcp)
# MAGIC     UNION ALL
# MAGIC     SELECT 'HCO',
# MAGIC            (SELECT COUNT(DISTINCT facility_id) FROM lifescience_casestudy.bronze.src_hco),
# MAGIC            (SELECT COUNT(DISTINCT facility_id) FROM lifescience_casestudy.silver.slv_hco),
# MAGIC            (SELECT COUNT(*) FROM lifescience_casestudy.silver.slv_hco)
# MAGIC     UNION ALL
# MAGIC     SELECT 'Product',
# MAGIC            (SELECT COUNT(DISTINCT ndc_code) FROM lifescience_casestudy.bronze.src_product),
# MAGIC            (SELECT COUNT(DISTINCT ndc_code) FROM lifescience_casestudy.silver.slv_product),
# MAGIC            (SELECT COUNT(*) FROM lifescience_casestudy.silver.slv_product)
# MAGIC     UNION ALL
# MAGIC     SELECT 'Sales Rep',
# MAGIC            (SELECT COUNT(DISTINCT CONCAT_WS('|', rep_emp_id, CAST(effective_date AS STRING)))
# MAGIC             FROM lifescience_casestudy.bronze.src_sales_rep),
# MAGIC            (SELECT COUNT(DISTINCT CONCAT_WS('|', rep_emp_id, CAST(effective_date AS STRING)))
# MAGIC             FROM lifescience_casestudy.silver.slv_sales_rep),
# MAGIC            (SELECT COUNT(*) FROM lifescience_casestudy.silver.slv_sales_rep)
# MAGIC     UNION ALL
# MAGIC     SELECT 'Daily Prescriptions',
# MAGIC            (SELECT COUNT(DISTINCT CONCAT_WS('|', CAST(trx_date AS STRING), npi_number,
# MAGIC                         facility_id, ndc_code, rep_emp_id, channel))
# MAGIC             FROM lifescience_casestudy.bronze.src_daily_prescriptions),
# MAGIC            (SELECT COUNT(DISTINCT CONCAT_WS('|', CAST(trx_date AS STRING), npi_number,
# MAGIC                         facility_id, ndc_code, rep_emp_id, channel))
# MAGIC             FROM lifescience_casestudy.silver.slv_daily_prescriptions),
# MAGIC            (SELECT COUNT(*) FROM lifescience_casestudy.silver.slv_daily_prescriptions)
# MAGIC )

# COMMAND ----------

# DBTITLE 1,CLC header
# MAGIC %md
# MAGIC ## 9. CLC — Column Level Check, Dimension Loads (Source → Silver)
# MAGIC
# MAGIC For every dimension load, each column's distinct and null counts must match the source after type casting (`CLC_STG_TGT`).

# COMMAND ----------

# DBTITLE 1,CLC column level check (SQL)
# MAGIC %sql
# MAGIC -- CLC — Column Level Check, dimension loads (CLC_STG_TGT)
# MAGIC -- Every dimension column is compared row-by-row between silver (T) and
# MAGIC -- bronze (S); the mismatch count must be 0.
# MAGIC SELECT Target_Table, Mismatch_Count,
# MAGIC        CASE WHEN Mismatch_Count = 0 THEN 'PASS' ELSE 'FAIL' END AS Pass_Fail
# MAGIC FROM (
# MAGIC     SELECT 'slv_calendar' AS Target_Table, COUNT(*) AS Mismatch_Count
# MAGIC     FROM lifescience_casestudy.silver.slv_calendar t
# MAGIC     LEFT JOIN lifescience_casestudy.bronze.src_calendar s
# MAGIC         ON t.calendar_date = CAST(s.calendar_date AS DATE)
# MAGIC     WHERE s.calendar_date IS NULL
# MAGIC        OR NOT (t.day_of_week <=> CAST(s.day_of_week AS INT))
# MAGIC        OR NOT (t.day_name <=> s.day_name)
# MAGIC        OR NOT (t.month_number <=> CAST(s.month_number AS INT))
# MAGIC        OR NOT (t.month_name <=> s.month_name)
# MAGIC        OR NOT (t.quarter <=> s.quarter)
# MAGIC        OR NOT (t.year <=> CAST(s.year AS INT))
# MAGIC        OR NOT (t.is_weekend <=> s.is_weekend)
# MAGIC     UNION ALL
# MAGIC     SELECT 'slv_hcp', COUNT(*)
# MAGIC     FROM lifescience_casestudy.silver.slv_hcp t
# MAGIC     LEFT JOIN lifescience_casestudy.bronze.src_hcp s ON t.npi_number = s.npi_number
# MAGIC     WHERE s.npi_number IS NULL
# MAGIC        OR NOT (t.first_name <=> s.first_name)
# MAGIC        OR NOT (t.last_name <=> s.last_name)
# MAGIC        OR NOT (t.specialty <=> s.specialty)
# MAGIC        OR NOT (t.state_license_number <=> s.state_license_number)
# MAGIC     UNION ALL
# MAGIC     SELECT 'slv_hco', COUNT(*)
# MAGIC     FROM lifescience_casestudy.silver.slv_hco t
# MAGIC     LEFT JOIN lifescience_casestudy.bronze.src_hco s ON t.facility_id = s.facility_id
# MAGIC     WHERE s.facility_id IS NULL
# MAGIC        OR NOT (t.facility_name <=> s.facility_name)
# MAGIC        OR NOT (t.facility_type <=> s.facility_type)
# MAGIC        OR NOT (t.city <=> s.city)
# MAGIC        OR NOT (t.state <=> s.state)
# MAGIC        OR NOT (t.zip_code <=> s.zip_code)
# MAGIC     UNION ALL
# MAGIC     SELECT 'slv_product', COUNT(*)
# MAGIC     FROM lifescience_casestudy.silver.slv_product t
# MAGIC     LEFT JOIN lifescience_casestudy.bronze.src_product s ON t.ndc_code = s.ndc_code
# MAGIC     WHERE s.ndc_code IS NULL
# MAGIC        OR NOT (t.brand_name <=> s.brand_name)
# MAGIC        OR NOT (t.dosage_form <=> s.dosage_form)
# MAGIC        OR NOT (t.strength <=> s.strength)
# MAGIC        OR NOT (t.therapeutic_class <=> s.therapeutic_class)
# MAGIC        OR NOT (t.wac_price <=> CAST(s.wac_price AS DECIMAL(10,2)))
# MAGIC     UNION ALL
# MAGIC     SELECT 'slv_sales_rep', COUNT(*)
# MAGIC     FROM lifescience_casestudy.bronze.src_sales_rep s
# MAGIC     LEFT JOIN lifescience_casestudy.silver.slv_sales_rep t
# MAGIC         ON s.rep_emp_id = t.rep_emp_id
# MAGIC        AND CAST(s.effective_date AS DATE) = t.effective_date
# MAGIC     WHERE t.rep_emp_id IS NULL
# MAGIC        OR NOT (s.rep_name <=> t.rep_name)
# MAGIC        OR NOT (s.territory_code <=> t.territory_code)
# MAGIC        OR NOT (s.region <=> t.region)
# MAGIC        OR NOT (s.role <=> t.role)
# MAGIC )

# COMMAND ----------

# DBTITLE 1,STRAT header
# MAGIC %md
# MAGIC ## 10. STRAT — Stratification Test (Source → Silver)
# MAGIC
# MAGIC Units dispensed are bucketed into strata; the source and silver distributions must match per bucket (`STRAT_SRC_TGT`).

# COMMAND ----------

# DBTITLE 1,STRAT stratification test (SQL)
# MAGIC %sql
# MAGIC -- STRAT — Stratification Test (STRAT_SRC_TGT)
# MAGIC -- Per trx_date aggregates (TRx / NRx / Units) must match between source
# MAGIC -- and the gold fact; totals and per-date distributions are compared.
# MAGIC SELECT Measure, Source_Total, Target_Total, Difference,
# MAGIC        CASE WHEN COALESCE(Difference, 1) = 0 THEN 'PASS' ELSE 'FAIL' END AS Pass_Fail
# MAGIC FROM (
# MAGIC     SELECT 'TRx_Count' AS Measure,
# MAGIC            (SELECT SUM(CAST(trx_count AS INT))
# MAGIC             FROM lifescience_casestudy.bronze.src_daily_prescriptions) AS Source_Total,
# MAGIC            (SELECT SUM(TRx_Count)
# MAGIC             FROM lifescience_casestudy.gold.fact_daily_commercial_sales) AS Target_Total,
# MAGIC            (SELECT SUM(TRx_Count) FROM lifescience_casestudy.gold.fact_daily_commercial_sales)
# MAGIC          - (SELECT SUM(CAST(trx_count AS INT))
# MAGIC             FROM lifescience_casestudy.bronze.src_daily_prescriptions) AS Difference
# MAGIC     UNION ALL
# MAGIC     SELECT 'NRx_Count',
# MAGIC            (SELECT SUM(CAST(nrx_count AS INT))
# MAGIC             FROM lifescience_casestudy.bronze.src_daily_prescriptions),
# MAGIC            (SELECT SUM(NRx_Count)
# MAGIC             FROM lifescience_casestudy.gold.fact_daily_commercial_sales),
# MAGIC            (SELECT SUM(NRx_Count) FROM lifescience_casestudy.gold.fact_daily_commercial_sales)
# MAGIC          - (SELECT SUM(CAST(nrx_count AS INT))
# MAGIC             FROM lifescience_casestudy.bronze.src_daily_prescriptions)
# MAGIC     UNION ALL
# MAGIC     SELECT 'Units_Dispensed',
# MAGIC            (SELECT SUM(CAST(units_dispensed AS INT))
# MAGIC             FROM lifescience_casestudy.bronze.src_daily_prescriptions),
# MAGIC            (SELECT SUM(Units_Dispensed)
# MAGIC             FROM lifescience_casestudy.gold.fact_daily_commercial_sales),
# MAGIC            (SELECT SUM(Units_Dispensed) FROM lifescience_casestudy.gold.fact_daily_commercial_sales)
# MAGIC          - (SELECT SUM(CAST(units_dispensed AS INT))
# MAGIC             FROM lifescience_casestudy.bronze.src_daily_prescriptions)
# MAGIC     UNION ALL
# MAGIC     SELECT 'Per-date aggregate mismatches', CAST(NULL AS BIGINT), CAST(NULL AS BIGINT),
# MAGIC            (SELECT COUNT(*)
# MAGIC             FROM (
# MAGIC                 SELECT CAST(trx_date AS DATE) AS d,
# MAGIC                        SUM(CAST(trx_count AS INT)) AS trx,
# MAGIC                        SUM(CAST(nrx_count AS INT)) AS nrx,
# MAGIC                        SUM(CAST(units_dispensed AS INT)) AS units
# MAGIC                 FROM lifescience_casestudy.bronze.src_daily_prescriptions
# MAGIC                 GROUP BY 1
# MAGIC             ) s
# MAGIC             FULL OUTER JOIN (
# MAGIC                 SELECT dd.Calendar_Date AS d,
# MAGIC                        SUM(f.TRx_Count) AS trx,
# MAGIC                        SUM(f.NRx_Count) AS nrx,
# MAGIC                        SUM(f.Units_Dispensed) AS units
# MAGIC                 FROM lifescience_casestudy.gold.fact_daily_commercial_sales f
# MAGIC                 JOIN lifescience_casestudy.gold.dim_date dd ON f.Date_Key = dd.Date_Key
# MAGIC                 GROUP BY 1
# MAGIC             ) t ON s.d = t.d
# MAGIC             WHERE s.d IS NULL OR t.d IS NULL
# MAGIC                OR s.trx <> t.trx OR s.nrx <> t.nrx OR s.units <> t.units)
# MAGIC )

# COMMAND ----------

# DBTITLE 1,REF_INT header
# MAGIC %md
# MAGIC ## 11. REF_INT — Referential Integrity Test (Fact)
# MAGIC
# MAGIC Every fact key must resolve in its dimension, surrogate keys must be non-null, and silver coverage must be 1:1 (`REF_INT_SRC_TGT`).

# COMMAND ----------

# DBTITLE 1,REF_INT referential integrity test (SQL)
# MAGIC %sql
# MAGIC -- REF_INT — Referential Integrity Test (REFERENTIAL INTEGRITY TEST)
# MAGIC -- Every fact foreign key must resolve in its dimension; orphans must be 0.
# MAGIC SELECT Check_Name, Violations,
# MAGIC        CASE WHEN Violations = 0 THEN 'PASS' ELSE 'FAIL' END AS Pass_Fail
# MAGIC FROM (
# MAGIC     SELECT 'Fact → dim_date' AS Check_Name, COUNT(*) AS Violations
# MAGIC     FROM lifescience_casestudy.gold.fact_daily_commercial_sales f
# MAGIC     LEFT ANTI JOIN lifescience_casestudy.gold.dim_date d ON f.Date_Key = d.Date_Key
# MAGIC     UNION ALL
# MAGIC     SELECT 'Fact → dim_hcp', COUNT(*)
# MAGIC     FROM lifescience_casestudy.gold.fact_daily_commercial_sales f
# MAGIC     LEFT ANTI JOIN lifescience_casestudy.gold.dim_hcp h ON f.HCP_Key = h.HCP_Key
# MAGIC     UNION ALL
# MAGIC     SELECT 'Fact → dim_hco', COUNT(*)
# MAGIC     FROM lifescience_casestudy.gold.fact_daily_commercial_sales f
# MAGIC     LEFT ANTI JOIN lifescience_casestudy.gold.dim_hco o ON f.HCO_Key = o.HCO_Key
# MAGIC     UNION ALL
# MAGIC     SELECT 'Fact → dim_product', COUNT(*)
# MAGIC     FROM lifescience_casestudy.gold.fact_daily_commercial_sales f
# MAGIC     LEFT ANTI JOIN lifescience_casestudy.gold.dim_product p ON f.Product_Key = p.Product_Key
# MAGIC     UNION ALL
# MAGIC     SELECT 'Fact → dim_sales_rep', COUNT(*)
# MAGIC     FROM lifescience_casestudy.gold.fact_daily_commercial_sales f
# MAGIC     LEFT ANTI JOIN lifescience_casestudy.gold.dim_sales_rep r ON f.Rep_Key = r.Rep_Key
# MAGIC     UNION ALL
# MAGIC     SELECT 'RIT_STG_TGT_1 combined (all 5 dims)', COUNT(*)
# MAGIC     FROM lifescience_casestudy.gold.fact_daily_commercial_sales f
# MAGIC     LEFT JOIN lifescience_casestudy.gold.dim_date d      ON f.Date_Key = d.Date_Key
# MAGIC     LEFT JOIN lifescience_casestudy.gold.dim_hcp h       ON f.HCP_Key = h.HCP_Key
# MAGIC     LEFT JOIN lifescience_casestudy.gold.dim_hco o       ON f.HCO_Key = o.HCO_Key
# MAGIC     LEFT JOIN lifescience_casestudy.gold.dim_product p   ON f.Product_Key = p.Product_Key
# MAGIC     LEFT JOIN lifescience_casestudy.gold.dim_sales_rep r ON f.Rep_Key = r.Rep_Key
# MAGIC     WHERE d.Date_Key IS NULL OR h.HCP_Key IS NULL OR o.HCO_Key IS NULL
# MAGIC        OR p.Product_Key IS NULL OR r.Rep_Key IS NULL
# MAGIC     UNION ALL
# MAGIC     SELECT 'Null surrogate keys in fact', COUNT(*)
# MAGIC     FROM lifescience_casestudy.gold.fact_daily_commercial_sales
# MAGIC     WHERE Date_Key IS NULL OR HCP_Key IS NULL OR HCO_Key IS NULL
# MAGIC        OR Product_Key IS NULL OR Rep_Key IS NULL
# MAGIC     UNION ALL
# MAGIC     SELECT 'Silver → fact coverage variance',
# MAGIC            ABS((SELECT COUNT(*) FROM lifescience_casestudy.gold.fact_daily_commercial_sales) -
# MAGIC                (SELECT COUNT(*) FROM lifescience_casestudy.silver.slv_daily_prescriptions))
# MAGIC )