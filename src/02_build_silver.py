# Databricks notebook source
from pyspark.sql import functions as F
from retailOps.silver import clean_table, validate_table

# COMMAND ----------
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
prefix = f"{catalog}.{schema}"

# COMMAND ----------
accepted = {}
rejected = []
for table in ("customers", "products", "stores", "orders", "order_items"):
    raw = spark.table(f"{prefix}.bronze_{table}")
    cleaned = clean_table(raw, table)

    references = {}
    if table == "orders":
        references = {"customer_id": accepted["customers"], "store_id": accepted["stores"]}
    elif table == "order_items":
        references = {"order_id": accepted["orders"], "product_id": accepted["products"]}

    good, bad = validate_table(cleaned, table, references)
    accepted[table] = good

    quarantine = bad.select(
        F.lit(table).alias("source_table"),
        F.to_json(F.struct(*[F.col(c) for c in raw.columns if c in bad.columns])).alias("record_json"),
        "source_file", "batch_id", "ingested_at", "reject_reason",
    )
    rejected.append(quarantine)

    # Snapshot load only: upsert/replay support comes in the next milestone.
    good.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{prefix}.silver_{table}"
    )
    print(f"silver_{table}: accepted={good.count()}, rejected={bad.count()}")

# COMMAND ----------
all_rejected = rejected[0]
for part in rejected[1:]:
    all_rejected = all_rejected.unionByName(part)
all_rejected.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{prefix}.rejected_records"
)
print(f"Total rejected: {all_rejected.count()}")
