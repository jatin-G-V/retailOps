"""Initial batch Silver transformation and validation for RetailOps."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

PRIMARY_KEYS = {
    "customers": "customer_id",
    "products": "product_id",
    "stores": "store_id",
    "orders": "order_id",
    "order_items": "order_item_id",
}


def clean_table(df: DataFrame, table: str) -> DataFrame:
    """Normalize strings and cast known columns to appropriate types."""
    if table not in PRIMARY_KEYS:
        raise ValueError(f"Unsupported table: {table}")

    for field in df.schema.fields:
        if field.dataType.typeName() == "string":
            df = df.withColumn(field.name, F.trim(F.col(field.name)))

    if table == "customers":
        df = df.withColumn("signup_date", F.expr("try_cast(signup_date AS DATE)"))
    elif table == "products":
        df = (df.withColumn("list_price", F.expr("try_cast(list_price AS DECIMAL(18,2))"))
                .withColumn("is_active", F.expr("try_cast(is_active AS BOOLEAN)")))
    elif table == "stores":
        df = (df.withColumn("opened_date", F.expr("try_cast(opened_date AS DATE)"))
                .withColumn("is_active", F.expr("try_cast(is_active AS BOOLEAN)")))
    elif table == "orders":
        df = (df.withColumn("order_date", F.expr("try_cast(order_date AS DATE)"))
                .withColumn("updated_at", F.expr("try_cast(updated_at AS TIMESTAMP)"))
                .withColumn("status", F.initcap(F.lower("status"))))
    elif table == "order_items":
        df = (df.withColumn("quantity", F.expr("try_cast(quantity AS INT)"))
                .withColumn("unit_price", F.expr("try_cast(unit_price AS DECIMAL(18,2))"))
                .withColumn("discount_pct", F.expr("try_cast(discount_pct AS DECIMAL(5,2))")))
    return df


def validate_table(df: DataFrame, table: str, references: dict | None = None) -> tuple[DataFrame, DataFrame]:
    """Return (valid rows, quarantined rows); references maps FK to accepted ID DataFrames."""
    reasons = []
    key = PRIMARY_KEYS[table]
    reasons.append(F.when(F.col(key).isNull() | (F.col(key) == ""), f"missing {key}"))

    if table == "customers":
        reasons.append(F.when(F.col("signup_date").isNull(), "invalid signup_date"))
    elif table == "products":
        reasons += [
            F.when(F.col("list_price").isNull() | (F.col("list_price") < 0), "invalid list_price"),
            F.when(F.col("is_active").isNull(), "invalid is_active"),
        ]
    elif table == "stores":
        reasons += [
            F.when(F.col("opened_date").isNull(), "invalid opened_date"),
            F.when(F.col("is_active").isNull(), "invalid is_active"),
        ]
    elif table == "orders":
        reasons += [
            F.when(F.col("customer_id").isNull() | (F.col("customer_id") == ""), "missing customer_id"),
            F.when(F.col("store_id").isNull() | (F.col("store_id") == ""), "missing store_id"),
            F.when(F.col("order_date").isNull(), "invalid order_date"),
            F.when(F.col("updated_at").isNull(), "invalid updated_at"),
            F.when(~F.col("status").isin("Completed", "Shipped", "Pending", "Cancelled") |
                   F.col("status").isNull(), "invalid status"),
        ]
    elif table == "order_items":
        reasons += [
            F.when(F.col("order_id").isNull() | (F.col("order_id") == ""), "missing order_id"),
            F.when(F.col("product_id").isNull() | (F.col("product_id") == ""), "missing product_id"),
            F.when(F.col("quantity").isNull() | (F.col("quantity") <= 0), "invalid quantity"),
            F.when(F.col("unit_price").isNull() | (F.col("unit_price") < 0), "invalid unit_price"),
            F.when(F.col("discount_pct").isNull() | ~F.col("discount_pct").between(0, 100), "invalid discount_pct"),
        ]

    df = df.withColumn("reject_reason", F.concat_ws("; ", *reasons))

    for fk, ref_df in (references or {}).items():
        ref_col = f"__known_{fk}"
        df = df.join(ref_df.select(F.col(fk).alias(ref_col)).distinct(),
                     F.col(fk) == F.col(ref_col), "left")
        df = df.withColumn(
            "reject_reason",
            F.concat_ws("; ", F.col("reject_reason"),
                        F.when(F.col(ref_col).isNull(), F.lit(f"unknown {fk}")))
        ).drop(ref_col)

    valid = df.filter(F.col("reject_reason") == "").drop("reject_reason")
    invalid = df.filter(F.col("reject_reason") != "")
    return valid, invalid
