# Databricks notebook source

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

prefix = f"{catalog}.{schema}"

# COMMAND ----------

rejected_count = spark.table(
    f"{prefix}.rejected_records"
).count()

print(f"Rejected records: {rejected_count}")

# Pass the result to the next Job task
dbutils.jobs.taskValues.set(
    key="rejected_count",
    value=int(rejected_count)
)

print("Quality check completed.")
