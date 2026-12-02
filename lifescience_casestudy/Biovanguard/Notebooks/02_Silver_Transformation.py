# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Silver Transformation — Title
# MAGIC %md
# MAGIC # BioVanguard Therapeutics — Silver Transformation Layer
# MAGIC
# MAGIC Cleanses and standardizes the six bronze sources (`lifescience_casestudy.bronze.src_*`) into conformed silver tables (`lifescience_casestudy.silver.slv_*`): trimming/casting, null and range filtering, and preserving **all** sales-rep assignment versions for SCD2 downstream.
# MAGIC
# MAGIC **Inputs:** `lifescience_casestudy.bronze.*`  
# MAGIC **Outputs:** `lifescience_casestudy.silver.slv_calendar`, `slv_hcp`, `slv_hco`, `slv_product`, `slv_sales_rep`, `slv_daily_prescriptions`  
# MAGIC **Column mapping reference:** `BIOVANGUARD_FACT_MAPPING.xlsx` (workspace)

# COMMAND ----------

# DBTITLE 1,Setup & Imports
# MAGIC %md
# MAGIC ## 1. Setup & Imports
# MAGIC
# MAGIC Imports the Spark SQL functions used across all cleansing steps.

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

# DBTITLE 1,Clean Calendar header
# MAGIC %md
# MAGIC ## 2. Clean Calendar Data → `slv_calendar`
# MAGIC
# MAGIC Casts dates and numeric parts, trims labels, and drops rows without a valid `calendar_date`. Note: the source carries no holiday attribute, so gold `Dim_Date.Is_Holiday` defaults to `'N'`.

# COMMAND ----------

# DBTITLE 1,Clean calendar
# Source calendar carries no holiday attribute; the gold Dim_Date
# defaults Is_Holiday to 'N' (documented limitation).
calendar_df = (
    spark.table("lifescience_casestudy.bronze.src_calendar")
    .select(
        F.to_date("calendar_date", "yyyy-MM-dd")
            .alias("calendar_date"),
        F.col("day_of_week").cast("int").alias("day_of_week"),
        F.trim("day_name").alias("day_name"),
        F.col("month_number").cast("int").alias("month_number"),
        F.trim("month_name").alias("month_name"),
        F.trim("quarter").alias("quarter"),
        F.col("year").cast("int").alias("year"),
        F.upper(F.trim("is_weekend")).alias("is_weekend"),
    )
    .filter(F.col("calendar_date").isNotNull())
)

calendar_df.write.format("delta").mode("overwrite").saveAsTable(
    "lifescience_casestudy.silver.slv_calendar"
)

print("slv_calendar:", calendar_df.count(), "rows")

# COMMAND ----------

# DBTITLE 1,Clean HCP/HCO header
# MAGIC %md
# MAGIC ## 3. Clean HCP & HCO Master Data → `slv_hcp`, `slv_hco`
# MAGIC
# MAGIC Trims identifiers and names, upper-cases state, and keeps only rows with a non-empty `npi_number` / `facility_id`.

# COMMAND ----------

# DBTITLE 1,Clean HCP and HCO
hcp_df = (
    spark.table("lifescience_casestudy.bronze.src_hcp")
    .select(
        F.trim("npi_number").alias("npi_number"),
        F.trim("first_name").alias("first_name"),
        F.trim("last_name").alias("last_name"),
        F.trim("specialty").alias("specialty"),
        F.trim("state_license_number")
            .alias("state_license_number"),
    )
    .filter(
        F.col("npi_number").isNotNull()
        & (F.col("npi_number") != "")
    )
)

hcp_df.write.format("delta").mode("overwrite").saveAsTable(
    "lifescience_casestudy.silver.slv_hcp"
)

hco_df = (
    spark.table("lifescience_casestudy.bronze.src_hco")
    .select(
        F.trim("facility_id").alias("facility_id"),
        F.trim("facility_name").alias("facility_name"),
        F.trim("facility_type").alias("facility_type"),
        F.trim("city").alias("city"),
        F.upper(F.trim("state")).alias("state"),
        F.trim("zip_code").alias("zip_code"),
    )
    .filter(
        F.col("facility_id").isNotNull()
        & (F.col("facility_id") != "")
    )
)

hco_df.write.format("delta").mode("overwrite").saveAsTable(
    "lifescience_casestudy.silver.slv_hco"
)

print("slv_hcp:", hcp_df.count(), "rows")
print("slv_hco:", hco_df.count(), "rows")

# COMMAND ----------

# DBTITLE 1,Clean Product header
# MAGIC %md
# MAGIC ## 4. Clean Product Master Data → `slv_product`
# MAGIC
# MAGIC Trims text attributes, casts `wac_price` to `decimal(10,2)`, and requires a non-empty `ndc_code`.

# COMMAND ----------

# DBTITLE 1,Clean product
product_df = (
    spark.table("lifescience_casestudy.bronze.src_product")
    .select(
        F.trim("ndc_code").alias("ndc_code"),
        F.trim("brand_name").alias("brand_name"),
        F.trim("dosage_form").alias("dosage_form"),
        F.trim("strength").alias("strength"),
        F.trim("therapeutic_class").alias("therapeutic_class"),
        F.col("wac_price").cast("decimal(10,2)").alias("wac_price"),
    )
    .filter(
        F.col("ndc_code").isNotNull()
        & (F.col("ndc_code") != "")
    )
)

product_df.write.format("delta").mode("overwrite").saveAsTable(
    "lifescience_casestudy.silver.slv_product"
)

print("slv_product:", product_df.count(), "rows")

# COMMAND ----------

# DBTITLE 1,Clean Sales Rep header
# MAGIC %md
# MAGIC ## 5. Clean Sales Rep Assignments → `slv_sales_rep`
# MAGIC
# MAGIC Loads **all** assignment versions (SCD2 history) — never deduplicated here — requiring `rep_emp_id` and `effective_date` to be present.

# COMMAND ----------

# DBTITLE 1,Clean combined sales rep assignments
rep_df = (
    spark.table("lifescience_casestudy.bronze.src_sales_rep")
    .select(
        F.trim("rep_emp_id").alias("rep_emp_id"),
        F.trim("rep_name").alias("rep_name"),
        F.trim("territory_code").alias("territory_code"),
        F.trim("region").alias("region"),
        F.trim("role").alias("role"),
        F.to_date("effective_date", "yyyy-MM-dd")
            .alias("effective_date"),
        F.col("source_batch"),
    )
    .filter(
        F.col("rep_emp_id").isNotNull()
        & (F.col("rep_emp_id") != "")
        & F.col("effective_date").isNotNull()
    )
)

rep_df.write.format("delta").mode("overwrite").saveAsTable(
    "lifescience_casestudy.silver.slv_sales_rep"
)

print("slv_sales_rep:", rep_df.count(), "rows (all assignment versions)")

# COMMAND ----------

# DBTITLE 1,Clean Prescriptions header
# MAGIC %md
# MAGIC ## 6. Clean Daily Prescriptions → `slv_daily_prescriptions`
# MAGIC
# MAGIC The fact-grain transaction table: casts TRx/NRx/units to `int`, `rebate_pct` to `decimal(7,5)` between 0 and 1, and rejects rows with null keys or negative measures.

# COMMAND ----------

# DBTITLE 1,Clean combined daily prescriptions
prescriptions_df = (
    spark.table("lifescience_casestudy.bronze.src_daily_prescriptions")
    .select(
        F.to_date("trx_date", "yyyy-MM-dd").alias("trx_date"),
        F.trim("npi_number").alias("npi_number"),
        F.trim("facility_id").alias("facility_id"),
        F.trim("ndc_code").alias("ndc_code"),
        F.trim("rep_emp_id").alias("rep_emp_id"),
        F.trim("channel").alias("channel"),
        F.col("trx_count").cast("int").alias("trx_count"),
        F.col("nrx_count").cast("int").alias("nrx_count"),
        F.col("units_dispensed").cast("int")
            .alias("units_dispensed"),
        F.col("rebate_pct").cast("decimal(7,5)").alias("rebate_pct"),
        F.col("source_batch"),
    )
    .filter(
        F.col("trx_date").isNotNull()
        & F.col("npi_number").isNotNull()
        & F.col("facility_id").isNotNull()
        & F.col("ndc_code").isNotNull()
        & F.col("rep_emp_id").isNotNull()
        & F.col("channel").isNotNull()
        & F.col("trx_count").isNotNull()
        & F.col("nrx_count").isNotNull()
        & F.col("units_dispensed").isNotNull()
        & F.col("rebate_pct").isNotNull()
        & (F.col("trx_count") >= 0)
        & (F.col("nrx_count") >= 0)
        & (F.col("units_dispensed") >= 0)
        & F.col("rebate_pct").between(0, 1)
    )
)

prescriptions_df.write.format("delta").mode("overwrite").saveAsTable(
    "lifescience_casestudy.silver.slv_daily_prescriptions"
)

print("slv_daily_prescriptions:", prescriptions_df.count(), "rows")

display(prescriptions_df)

# COMMAND ----------

# DBTITLE 1,Row count summary header
# MAGIC %md
# MAGIC ## 7. Silver Layer Row Count Summary
# MAGIC
# MAGIC Row counts for every silver table after cleansing.

# COMMAND ----------

# DBTITLE 1,Silver row count summary
silver_tables = [
    "slv_calendar",
    "slv_hcp",
    "slv_hco",
    "slv_product",
    "slv_sales_rep",
    "slv_daily_prescriptions",
]

for table_name in silver_tables:
    full_name = f"lifescience_casestudy.silver.{table_name}"
    print(full_name, spark.table(full_name).count())

# COMMAND ----------

# DBTITLE 1,Validation header
# MAGIC %md
# MAGIC ## 8. Data Validation — Silver→Gold Mapping (aligned to `BIOVANGUARD_FACT_MAPPING.xlsx`)
# MAGIC
# MAGIC Validates the gold fact against the mapping document's terms: key uniqueness, join conditions (orphan dimension keys), datatype conformance, measure transformations (`Net = Gross − Rebate`, `current(time_stamp)` for `Loaded_At`), and silver→gold row reconciliation.

# COMMAND ----------

# DBTITLE 1,Mapping-conformance data validation
from pyspark.sql import functions as F

# Mapping specification source: BIOVANGUARD_FACT_MAPPING.xlsx (Fact sheet)
fact = spark.table("lifescience_casestudy.gold.fact_daily_commercial_sales")
results = []

# 1. Key uniqueness (Fact_Business_Key)
total = fact.count()
distinct_keys = fact.select("Fact_Business_Key").distinct().count()
results.append(
    ("Key uniqueness (Fact_Business_Key)",
     "PASS" if total == distinct_keys else "FAIL",
     f"{total} rows / {distinct_keys} distinct keys")
)

# 2. Join conditions from the mapping: every fact key must exist in its dimension
dim_checks = {
    "DIM_DATE": ("Date_Key", "lifescience_casestudy.gold.dim_date", "Date_Key"),
    "DIM_HCP": ("HCP_Key", "lifescience_casestudy.gold.dim_hcp", "HCP_Key"),
    "DIM_HCO": ("HCO_Key", "lifescience_casestudy.gold.dim_hco", "HCO_Key"),
    "DIM_PRODUCT": ("Product_Key", "lifescience_casestudy.gold.dim_product", "Product_Key"),
    "DIM_SALES_REP": ("Rep_Key", "lifescience_casestudy.gold.dim_sales_rep", "Rep_Key"),
}
for dim, (fk, dim_tbl, dk) in dim_checks.items():
    dim_df = spark.table(dim_tbl)
    orphans = fact.join(dim_df, fact[fk] == dim_df[dk], "left_anti").count()
    results.append(
        (f"Orphan keys: {dim}",
         "PASS" if orphans == 0 else "FAIL",
         f"{orphans} orphan fact keys")
    )

# 3. Measure transformation: NET_SALES_AMOUNT = GROSS_SALES_AMOUNT - REBATE_AMOUNT
net_mismatch = fact.filter(
    F.abs(F.col("Net_Sales_Amount") - (F.col("Gross_Sales_Amount") - F.col("Rebate_Amount"))) > 0.01
).count()
results.append(
    ("Net = Gross - Rebate",
     "PASS" if net_mismatch == 0 else "FAIL",
     f"{net_mismatch} mismatched rows")
)

# 4. Loaded_At = current(time_stamp) and populated
null_load = fact.filter(F.col("Loaded_At").isNull()).count()
results.append(
    ("Loaded_At populated (current time_stamp)",
     "PASS" if null_load == 0 else "FAIL",
     f"{null_load} null timestamps")
)

# 5. Silver to gold row reconciliation
silver_rows = spark.table("lifescience_casestudy.silver.slv_daily_prescriptions").count()
results.append(
    ("Silver to gold row reconciliation",
     "PASS" if total == silver_rows else "FAIL",
     f"gold {total} vs silver {silver_rows}")
)

# 6. Datatype conformance vs mapping (INT keys/measures, DECIMAL(18,2) amounts)
expected_types = {
    "Date_Key": "int", "HCP_Key": "int", "HCO_Key": "int",
    "Product_Key": "int", "Rep_Key": "int",
    "TRx_Count": "int", "NRx_Count": "int", "Units_Dispensed": "int",
    "Gross_Sales_Amount": "decimal(18,2)",
    "Rebate_Amount": "decimal(18,2)",
    "Net_Sales_Amount": "decimal(18,2)",
    "Loaded_At": "timestamp",
}
actual_types = {f.name: f.dataType.simpleString() for f in fact.schema.fields}
type_fails = [c for c, t in expected_types.items() if actual_types.get(c) != t]
results.append(
    ("Datatype conformance (Fact sheet mapping)",
     "PASS" if not type_fails else "FAIL",
     "all columns conform" if not type_fails else str(type_fails))
)

validation_df = spark.createDataFrame(results, ["Validation_Check", "Status", "Detail"])
display(validation_df)
failed = validation_df.filter("Status = 'FAIL'").count()
print(f"{len(results) - failed}/{len(results)} checks passed")