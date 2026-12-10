# Databricks notebook source

from pyspark.sql import functions as F

from retailOps.gold import (
    build_order_revenue,
    build_daily_revenue,
    build_region_revenue,
    build_category_revenue,
)

# COMMAND ----------

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

prefix = f"{catalog}.{schema}"

# COMMAND ----------

# Basic quality gate: do not publish Gold if
# the current snapshot has rejected records.

rejected_count = spark.table(
    f"{prefix}.rejected_records"
).count()

print(f"Rejected records: {rejected_count}")

if rejected_count > 0:
    raise ValueError(
        f"Gold publication blocked: "
        f"{rejected_count} rejected records found"
    )

# COMMAND ----------

orders = spark.table(f"{prefix}.silver_orders")
items = spark.table(f"{prefix}.silver_order_items")
stores = spark.table(f"{prefix}.silver_stores")
products = spark.table(f"{prefix}.silver_products")

# COMMAND ----------

order_revenue = build_order_revenue(orders, items)

daily = build_daily_revenue(order_revenue)
region = build_region_revenue(order_revenue, stores)
category = build_category_revenue(
    orders, items, products
)

# COMMAND ----------

gold_tables = {
    "gold_daily_revenue": daily,
    "gold_region_revenue": region,
    "gold_category_revenue": category,
}

for table_name, df in gold_tables.items():
    target = f"{prefix}.{table_name}"

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target)
    )

    print(f"Created {target}: {df.count()} rows")
