# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Data Gap Monitor - Reconcile all months
# MAGIC For every active table in the control table, compares row counts per month between
# MAGIC source and target and rewrites the status table.
# MAGIC
# MAGIC | status | meaning | UI colour |
# MAGIC |---|---|---|
# MAGIC | OK | counts match | green |
# MAGIC | MISMATCH | data loaded but counts differ | yellow |
# MAGIC | MISSING | source has data, target has none | red |
# MAGIC | NO_SOURCE | neither side has data | grey |

# COMMAND ----------

from pyspark.sql import functions as F

CONTROL_TABLE = "dev_bronze.gapfinder.control"
STATUS_TABLE = "dev_bronze.gapfinder.load_status"

controls = spark.table(CONTROL_TABLE).filter(F.col("active")).collect()
print(f"Reconciling {len(controls)} table(s)")

# COMMAND ----------

def reconcile(table_name: str, source_table:str, target_table:str, date_column:str):
    month_of_row = F.date_format(F.to_date(F.col(date_column)), "yyyy-MM")

    src = ( spark.table(source_table).groupBy(month_of_row.alias("load_month"))
           .agg(F.count("*").alias("source_count"))
           .filter(F.col("load_month").isNotNull()))
    
    tgt = ( spark.table(target_table).groupBy(month_of_row.alias("load_month"))
           .agg(F.count("*").alias("target_count"))
           )
    
    #Expected months" every month from the first to the last month seen in the source.
    lo, hi = src.agg(F.min("load_month"), F.max("load_month")).collect()[0]
   
    if lo is None:
       print(f"{table_name}: source is empty:skipping")
       return
    calendar = spark.sql(f"""SELECT date_format(m,'yyyy-MM') as load_month FROM (SELECT explode(sequence(to_date('{lo}'), to_date('{hi}'), interval 1 month)) AS m)""")

    calendar.show()

    status_df = (
        calendar.join(src,"load_month","left")
        .join(tgt,"load_month","full")  # also keeps target months outside the source range
        .fillna(0, ["source_count","target_count"])
        .withColumn("status", F.when((F.col("source_count")==0) & (F.col("target_count")==0),"NO_SOURCE")
                                     .when(F.col("target_count")==0,"MISSING")
                                     .when(F.col("source_count") != F.col("target_count"),"MISMATCH")
                                     .otherwise("OK")
                                     )
        .withColumn("table_name",F.lit(table_name))
        .withColumn("checked_at",F.current_timestamp())
        .select("table_name","load_month","source_count","target_count","status","checked_at")
    )


    status_df.createOrReplaceTempView("new_status")


    spark.sql(f"""
              MERGE INTO {STATUS_TABLE} AS t USING new_status AS s on t.table_name =s.table_name and t.load_month=s.load_month
              WHEN MATCHED THEN UPDATE SET *
              WHEN NOT MATCHED THEN INSERT *
              WHEN NOT MATCHED BY SOURCE AND t.table_name= '{table_name}' THEN DELETE""")
    
    summary = status_df.groupBy("status").count().collect()
    print(f"{table_name}: "+",".join(f"{r['status']}={r['count']}" for r in summary))


# COMMAND ----------

    
for c in controls:
    reconcile(c.table_name, c.source_table, c.target_table, c.date_column)


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT table_name, status, count(*) AS months
# MAGIC FROM dev_bronze.gapfinder.load_status
# MAGIC GROUP BY ALL
# MAGIC ORDER BY table_name, status