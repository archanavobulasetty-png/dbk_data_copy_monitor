# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Data Gap Monitor - Load one month
# MAGIC Copies one month of data from the source table to the target table, then updates
# MAGIC the status table for that month.
# MAGIC
# MAGIC **Parameters** (job parameters with the same names fill these widgets):
# MAGIC - `table_name`: a `table_name` from `dev_bronze.gapfinder.control`, e.g. `asia_orders`
# MAGIC - `load_month`: the month to load, format `YYYY-MM`, e.g. `1992-03`
# MAGIC
# MAGIC Safe to re-run: the month is overwritten (replaceWhere), never appended twice.

# COMMAND ----------

import  json
import re


from pyspark.sql import functions as F

CONTROL_TABLE = "dev_bronze.gapfinder.control"
STATUS_TABLE = "dev_bronze.gapfinder.load_status"


dbutils.widgets.text("table_name", "asia_orders")
dbutils.widgets.text("load_month","")

table_name = dbutils.widgets.get("table_name").strip()
load_month = dbutils.widgets.get("load_month").strip()




# COMMAND ----------

#  --- 1. Validate parameters 
if not re.fullmatch(r"(19|20)\d{2}-(0[1-9]|1[0-2])", load_month):
  raise ValueError(f"Invalid load_month: {load_month}")

cfg_rows = (spark.table(CONTROL_TABLE).filter((F.col("table_name") == table_name) & F.col("active")).collect())

if len(cfg_rows) != 1:
    raise ValueError(f"Invalid table_name: {table_name}")





# COMMAND ----------

cfg = cfg_rows[0]
source_table, target_table, date_column = cfg.source_table, cfg.target_table, cfg.date_column
print(f"Loading {load_month}: {source_table} -> {target_table} (by {date_column})")

# COMMAND ----------

# 2. Read the month from the source and overwrite the month in the target table

month_of_row = F.date_format(F.to_date(F.col(date_column)), "yyyy-MM")

month_df =(spark.table(source_table)
            .filter(month_of_row == load_month)
            .withColumn("load_month", F.lit(load_month))
            .withColumn("loaded_at", F.current_timestamp())
)

source_count = month_df.count()

month_df.printSchema()

(month_df.write.format("delta").mode("overwrite").option("replaceWhere",f"load_month" + "='" + load_month + "'").saveAsTable(target_table))

target_count = spark.table(target_table).filter(F.col("Load_month") == load_month).count()

print(f"Loaded {source_count} rows from {source_table} to {target_table} for {load_month}")



# COMMAND ----------

#  ---3. Update the status row for this month

def classify(src: int, tgt: int) -> str:
    if src == 0 and tgt ==0:
        return "NO_SOURCE"
    elif src != tgt:
        return "MISMATCH"
    elif tgt == 0:
        return "MISSING"
    else:
        return "OK"

status = classify (source_count, target_count)

(spark.createDataFrame([(table_name, load_month, source_count, target_count,status)],  "table_name STRING, load_month STRING, source_count BIGINT, target_count BIGINT, status STRING",
    ).withColumn("checked_at", F.current_timestamp())
.createOrReplaceTempView("new_status"))



spark.sql(f"""MERGE INTO {STATUS_TABLE} t
USING new_status s
ON t.table_name = s.table_name AND t.load_month = s.load_month
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *""")

result = {
    "table_name": table_name,
    "load_month": load_month,
    "source_count": source_count,
    "target_count": target_count,
    "status": status,
}
print(result)
dbutils.notebook.exit(json.dumps(result))

# COMMAND ----------



# COMMAND ----------

# MAGIC %sql
# MAGIC describe dev_bronze.gapfinder.load_status

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from dev_bronze.gapfinder.load_status