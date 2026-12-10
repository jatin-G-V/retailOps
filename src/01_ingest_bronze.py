# Databricks notebook source

from retailOps.bronze import (
    read_csv,
    add_ingestion_metadata,
    merge_bronze,
)

# COMMAND ----------

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "")
dbutils.widgets.text("source_path", "")
dbutils.widgets.text("table_name", "")
dbutils.widgets.text("batch_id", "")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
source_path = dbutils.widgets.get("source_path")
table_name = dbutils.widgets.get("table_name")
batch_id = dbutils.widgets.get("batch_id")

target_table = f"{catalog}.{schema}.{table_name}"

# COMMAND ----------

raw_df = read_csv(spark, source_path)

bronze_df = add_ingestion_metadata(
    raw_df,
    batch_id
)

print(f"Source: {source_path}")
print(f"Target: {target_table}")
print(f"Batch: {batch_id}")
print(f"Incoming records: {bronze_df.count()}")

# COMMAND ----------

merge_bronze(
    spark=spark,
    incoming=bronze_df,
    target_table=target_table,
    table_name=table_name,
)

print(
    f"Records after MERGE: "
    f"{spark.table(target_table).count()}"
)
