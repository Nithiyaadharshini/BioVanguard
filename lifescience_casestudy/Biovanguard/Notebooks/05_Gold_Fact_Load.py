# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Gold Fact Load — Title
# MAGIC %md
# MAGIC # BioVanguard Therapeutics — Gold Fact Load (Step 5)
# MAGIC
# MAGIC Maps silver prescriptions to gold dimension keys (SCD2 point-in-time rep join), computes revenue measures (**Gross = Units × WAC, Rebate = Gross × Rebate %, Net = Gross − Rebate**), stages the batch in a gold staging table, then incrementally MERGEs into the fact table with a SHA-256 business key for idempotency. Every run is logged to the gold ETL control table (`etl_load_control`) with the source max-date watermark.
# MAGIC
# MAGIC **Inputs:** `lifescience_casestudy.silver.slv_daily_prescriptions` + gold dimensions  
# MAGIC **Outputs:** `lifescience_casestudy.gold.fact_daily_commercial_sales`

# COMMAND ----------

# DBTITLE 1,Setup header
# MAGIC %md
# MAGIC ## 1. Setup & Imports
# MAGIC
# MAGIC Imports Spark functions and the Delta Lake table API used for the incremental merge.

# COMMAND ----------

from pyspark.sql import functions as F
from delta.tables import DeltaTable

# COMMAND ----------

# DBTITLE 1,ETL control table header
# MAGIC %md
# MAGIC ## 1b. ETL Control & Staging Tables (Load Log / Watermark)
# MAGIC
# MAGIC Creates the gold control table that records every incremental load: load timestamp, source/target objects, source max-date watermark, rows read/inserted, final row count, and status. Also defines the staging table constant — every batch is landed there (full overwrite) before being merged, making the load inspectable and retryable.

# COMMAND ----------

# DBTITLE 1,Create ETL control table
CONTROL_TABLE = "lifescience_casestudy.gold.etl_load_control"
SILVER_SOURCE = "lifescience_casestudy.silver.slv_daily_prescriptions"
STAGING_TABLE = "lifescience_casestudy.gold.stg_fact_daily_commercial_sales"

spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS {CONTROL_TABLE} (
        Load_Timestamp  TIMESTAMP,
        Source_Object   STRING,
        Target_Object   STRING,
        Source_Max_Date DATE,
        Rows_Read       BIGINT,
        Rows_Inserted   BIGINT,
        Final_Row_Count BIGINT,
        Status          STRING,
        Run_Note        STRING
    )
    USING DELTA
    """
)

print("Control table ensured:", CONTROL_TABLE)
print("Existing control rows:", spark.table(CONTROL_TABLE).count())

# COMMAND ----------

# DBTITLE 1,Fact build header
# MAGIC %md
# MAGIC ## 2. Fact Build Function (Joins, Measures, Business Key)
# MAGIC
# MAGIC Joins silver prescriptions to all five gold dimensions — the rep join is **point-in-time** on the transaction date (SCD2 historical territory truth) — then computes Gross = Units × WAC, Rebate = Gross × Rebate %, Net = Gross − Rebate, and a SHA-256 `Fact_Business_Key`.

# COMMAND ----------

# DBTITLE 1,Build fact from combined source
FACT_TABLE = "lifescience_casestudy.gold.fact_daily_commercial_sales"

def build_fact():
    """Maps the single combined prescription source to dimension keys
    and computes revenue measures per the documented definitions:
    Gross = Units * WAC, Rebate = Gross * Rebate_Pct, Net = Gross - Rebate.
    The rep join uses the assignment version effective on the
    transaction date (historical territory truth)."""

    sales = spark.table(
        "lifescience_casestudy.silver.slv_daily_prescriptions"
    ).alias("s")

    date_dim = spark.table(
        "lifescience_casestudy.gold.dim_date"
    ).alias("d")

    hcp_dim = spark.table(
        "lifescience_casestudy.gold.dim_hcp"
    ).alias("h")

    hco_dim = spark.table(
        "lifescience_casestudy.gold.dim_hco"
    ).alias("o")

    product_dim = spark.table(
        "lifescience_casestudy.gold.dim_product"
    ).alias("p")

    rep_dim = spark.table(
        "lifescience_casestudy.gold.dim_sales_rep"
    ).alias("r")

    joined = (
        sales
        .join(date_dim, F.col("s.trx_date") == F.col("d.Calendar_Date"), "inner")
        .join(hcp_dim, F.col("s.npi_number") == F.col("h.NPI_Number"), "inner")
        .join(hco_dim, F.col("s.facility_id") == F.col("o.Facility_ID"), "inner")
        .join(product_dim, F.col("s.ndc_code") == F.col("p.NDC_Code"), "inner")
        .join(
            rep_dim,
            (
                (F.col("s.rep_emp_id") == F.col("r.Rep_Employee_ID"))
                & (F.col("s.trx_date") >= F.col("r.Effective_Start_Date"))
                & (F.col("s.trx_date") <= F.col("r.Effective_End_Date"))
            ),
            "inner",
        )
    )

    fact = joined.select(
        F.col("d.Date_Key").alias("Date_Key"),
        F.col("h.HCP_Key").alias("HCP_Key"),
        F.col("o.HCO_Key").alias("HCO_Key"),
        F.col("p.Product_Key").alias("Product_Key"),
        F.col("r.Rep_Key").alias("Rep_Key"),
        F.col("s.channel").alias("Channel_Type"),
        F.col("s.trx_count").alias("TRx_Count"),
        F.col("s.nrx_count").alias("NRx_Count"),
        F.col("s.units_dispensed").alias("Units_Dispensed"),
        F.col("p.WAC_Price").alias("WAC_Price"),
        F.col("s.rebate_pct").alias("Rebate_Pct"),
    )

    fact = (
        fact
        .withColumn(
            "Gross_Sales_Amount",
            (F.col("Units_Dispensed") * F.col("WAC_Price")).cast("decimal(18,2)"),
        )
        .withColumn(
            "Rebate_Amount",
            (F.col("Gross_Sales_Amount") * F.col("Rebate_Pct")).cast("decimal(18,2)"),
        )
        .withColumn(
            "Net_Sales_Amount",
            (F.col("Gross_Sales_Amount") - F.col("Rebate_Amount")).cast("decimal(18,2)"),
        )
    )

    key_columns = [
        "Date_Key", "HCP_Key", "HCO_Key",
        "Product_Key", "Rep_Key", "Channel_Type",
    ]

    fact = (
        fact
        .withColumn(
            "Fact_Business_Key",
            F.sha2(
                F.concat_ws(
                    "||",
                    *[
                        F.coalesce(F.col(c).cast("string"), F.lit("<NULL>"))
                        for c in key_columns
                    ],
                ),
                256,
            ),
        )
        .withColumn("Loaded_At", F.current_timestamp())
    )

    return fact.select(
        "Fact_Business_Key",
        "Date_Key", "HCP_Key", "HCO_Key",
        "Product_Key", "Rep_Key", "Channel_Type",
        "TRx_Count", "NRx_Count", "Units_Dispensed",
        "Gross_Sales_Amount", "Rebate_Amount", "Net_Sales_Amount",
        "Loaded_At",
    )

# COMMAND ----------

# DBTITLE 1,Merge function header
# MAGIC %md
# MAGIC ## 3. Incremental MERGE Function (Duplicate Validation)
# MAGIC
# MAGIC Rejects staged batches with duplicate business keys, then MERGEs only new records (`whenNotMatchedInsertAll`) so re-runs never duplicate rows. The merge reads from the **staging table**, so the batch is inspectable and retryable before it touches the fact. Each run is logged to the ETL control table with rows read/inserted and the source max-date watermark.

# COMMAND ----------

# DBTITLE 1,Validate and incremental merge
def validate_and_merge(run_note="manual run"):
    """Reads the staged batch, validates business-key uniqueness,
    then incrementally inserts only new records into the fact table.
    Repeated execution does not create duplicates (MERGE
    whenNotMatchedInsertAll). Every run is logged to the ETL control
    table with the source watermark (max transaction date) so loads
    are auditable and repeatable."""

    source_fact_df = spark.table(STAGING_TABLE)

    duplicate_keys = (
        source_fact_df
        .groupBy("Fact_Business_Key")
        .count()
        .filter(F.col("count") > 1)
    )

    if duplicate_keys.limit(1).count() > 0:
        raise ValueError(
            "Duplicate fact business keys found in staged batch."
        )

    rows_read = source_fact_df.count()
    count_before = spark.table(FACT_TABLE).count()

    watermark = (
        spark.table(SILVER_SOURCE)
        .agg(F.max("trx_date").alias("max_date"))
        .collect()[0][0]
    )

    target = DeltaTable.forName(spark, FACT_TABLE)

    (
        target.alias("t")
        .merge(
            source_fact_df.alias("s"),
            "t.Fact_Business_Key = s.Fact_Business_Key",
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    final_row_count = spark.table(FACT_TABLE).count()
    rows_inserted = final_row_count - count_before
    status = "SUCCESS" if rows_inserted > 0 else "SUCCESS - NO NEW ROWS"

    spark.sql(
        f"""
        INSERT INTO {CONTROL_TABLE} VALUES
        (current_timestamp(),
         '{SILVER_SOURCE}',
         '{FACT_TABLE}',
         '{watermark}',
         {rows_read},
         {rows_inserted},
         {final_row_count},
         '{status}',
         '{run_note}')
        """
    )

    print(
        "Current fact row count:", final_row_count,
        "| rows inserted:", rows_inserted,
        "| source watermark:", watermark,
    )

# COMMAND ----------

# DBTITLE 1,Build batch header
# MAGIC %md
# MAGIC ## 4. Build Fact Batch
# MAGIC
# MAGIC Materializes the transformed fact batch (expected 200 rows for the current source).

# COMMAND ----------

# DBTITLE 1,Build fact batch
all_fact = build_fact()

print("Transformed source rows:", all_fact.count())

# COMMAND ----------

# DBTITLE 1,Staging table header
# MAGIC %md
# MAGIC ## 4b. Stage the Batch (Staging Table)
# MAGIC
# MAGIC Lands the transformed batch into the gold staging table (`stg_fact_daily_commercial_sales`, full overwrite per run) so the incremental MERGE reads from a persisted, inspectable snapshot — enabling retry and post-failure debugging before anything touches the fact table.

# COMMAND ----------

# DBTITLE 1,Stage batch into staging table
(
    all_fact
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(STAGING_TABLE)
)

staged = spark.table(STAGING_TABLE)
print("Staged rows:", staged.count())
print("Distinct business keys:", staged.select("Fact_Business_Key").distinct().count())

# COMMAND ----------

# DBTITLE 1,Initial load header
# MAGIC %md
# MAGIC ## 5. Initial Load (Table Creation + MERGE)
# MAGIC
# MAGIC Creates the fact table if missing, then merges the **staged** batch — inserts only new business keys.

# COMMAND ----------

# DBTITLE 1,Ensure fact table and run initial load
(
    spark.table(STAGING_TABLE).limit(0)
    .write
    .format("delta")
    .mode("ignore")
    .saveAsTable(FACT_TABLE)
)

validate_and_merge()

# COMMAND ----------

# DBTITLE 1,Idempotency header
# MAGIC %md
# MAGIC ## 6. Idempotency Re-run Check
# MAGIC
# MAGIC Re-runs the merge — the row count must stay the same (no duplicates from repeated loads).

# COMMAND ----------

# DBTITLE 1,Idempotency re-run
# Idempotency check: re-running the incremental load from the same
# staged batch must not create duplicate fact records.
validate_and_merge()

# COMMAND ----------

# DBTITLE 1,Preview header
# MAGIC %md
# MAGIC ## 7. Fact Table Preview
# MAGIC
# MAGIC Preview of the loaded fact ordered by date and rep.

# COMMAND ----------

# DBTITLE 1,Preview fact table
display(
    spark.table(FACT_TABLE)
    .orderBy("Date_Key", "Rep_Key")
)

# COMMAND ----------

# DBTITLE 1,Control table history header
# MAGIC %md
# MAGIC ## 8. ETL Control Table History
# MAGIC
# MAGIC Shows every recorded incremental load with its source watermark, rows read/inserted, final row count, and status — newest runs first.

# COMMAND ----------

# DBTITLE 1,Preview ETL control table
display(
    spark.table(CONTROL_TABLE).orderBy(F.col("Load_Timestamp").desc())
)