
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def read_csv(spark: SparkSession, source_path: str) -> DataFrame:
    """Read raw CSV data without inferring data types."""

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .csv(source_path)
    )

    return df


def add_ingestion_metadata(df: DataFrame, batch_id: str) -> DataFrame:
    """Add metadata columns to the raw DataFrame."""

    return (
        df.withColumn("source_file", F.col("_metadata.file_path"))
          .withColumn("batch_id", F.lit(batch_id))
          .withColumn("ingested_at", F.current_timestamp())
    )



from pyspark.sql import functions as F


PRIMARY_KEYS = {
    "bronze_customers": "customer_id",
    "bronze_products": "product_id",
    "bronze_stores": "store_id",
    "bronze_orders": "order_id",
    "bronze_order_items": "order_item_id",
}

METADATA_COLUMNS = {
    "source_file",
    "batch_id",
    "ingested_at",
}


def merge_bronze(spark, incoming, target_table, table_name):
    """Insert new records and update changed existing records."""
    from delta.tables import DeltaTable
    if table_name not in PRIMARY_KEYS:
        raise ValueError(f"Unsupported table: {table_name}")

    primary_key = PRIMARY_KEYS[table_name]

    # Check incoming primary keys.
    invalid = incoming.filter(
        F.col(primary_key).isNull()
        | (F.trim(F.col(primary_key)) == "")
    )

    if invalid.limit(1).count() > 0:
        raise ValueError(
            f"Null or empty primary key found: {primary_key}"
        )

    # MERGE must receive at most one incoming row per key.
    duplicates = (
        incoming.groupBy(primary_key)
        .count()
        .filter(F.col("count") > 1)
    )

    if duplicates.limit(1).count() > 0:
        raise ValueError(
            f"Duplicate {primary_key} found in incoming batch"
        )

    # First-time initialization, if the table doesn't exist.
    if not spark.catalog.tableExists(target_table):
        (
            incoming.write
            .format("delta")
            .mode("errorifexists")
            .saveAsTable(target_table)
        )
        return

    target_df = spark.table(target_table)

    if set(incoming.columns) != set(target_df.columns):
        raise ValueError(
            f"Schema mismatch in {table_name}. "
            "Inspect source and target columns before merging."
        )

    target_duplicates = (
        target_df.groupBy(primary_key)
        .count()
        .filter(F.col("count") > 1)
    )

    if target_duplicates.limit(1).count() > 0:
        raise ValueError(
            f"Existing table has duplicate {primary_key} values"
        )

    source_columns = [
        name
        for name in incoming.columns
        if name not in METADATA_COLUMNS
    ]

    # Detect actual source-data changes, not changes in
    # ingestion timestamp or batch metadata.
    changed_condition = " OR ".join(
        f"NOT (t.`{name}` <=> s.`{name}`)"
        for name in source_columns
    )

    # Orders have updated_at, which we can use to guard
    # against older source updates replacing newer ones.
    if table_name == "bronze_orders" and "updated_at" in source_columns:
        newer_condition = """
            (
                try_cast(t.`updated_at` AS TIMESTAMP) IS NULL
                OR (
                    try_cast(s.`updated_at` AS TIMESTAMP)
                    >= try_cast(t.`updated_at` AS TIMESTAMP)
                )
            )
        """
        changed_condition = (
            f"({changed_condition}) AND {newer_condition}"
        )

    target = DeltaTable.forName(spark, target_table)

    (
        target.alias("t")
        .merge(
            incoming.alias("s"),
            f"t.`{primary_key}` = s.`{primary_key}`"
        )
        .whenMatchedUpdate(
            condition=changed_condition,
            set={
                name: f"s.`{name}`"
                for name in incoming.columns
            }
        )
        .whenNotMatchedInsertAll()
        .execute()
    )
