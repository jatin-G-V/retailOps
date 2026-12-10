
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_order_revenue(
    orders: DataFrame,
    items: DataFrame
) -> DataFrame:
    """Calculate revenue for each completed order."""

    completed = orders.filter(
        F.col("status") == "Completed"
    )

    item_amounts = items.withColumn(
        "item_revenue",
        F.col("quantity")
        * F.col("unit_price")
        * (
            F.lit(1).cast("decimal(10,2)")
            - F.col("discount_pct")
            / F.lit(100).cast("decimal(10,2)")
        )
    )

    totals = item_amounts.groupBy("order_id").agg(
        F.sum("item_revenue").alias("order_revenue")
    )

    return (
        completed.join(totals, "order_id", "left")
        .withColumn(
            "order_revenue",
            F.coalesce(
                F.round("order_revenue", 2),
                F.lit(0).cast("decimal(18,2)")
            )
        )
    )


def build_daily_revenue(order_revenue: DataFrame) -> DataFrame:
    """Revenue and average order value by date."""

    return (
        order_revenue.groupBy("order_date")
        .agg(
            F.round(
                F.sum("order_revenue"), 2
            ).alias("total_revenue"),
            F.countDistinct("order_id")
             .alias("completed_order_count")
        )
        .withColumn(
            "average_order_value",
            F.round(
                F.col("total_revenue")
                / F.col("completed_order_count"),
                2
            )
        )
    )


def build_region_revenue(
    order_revenue: DataFrame,
    stores: DataFrame
) -> DataFrame:
    """Revenue grouped by store region."""

    orders_with_regions = order_revenue.join(
        stores.select("store_id", "region"),
        "store_id",
        "inner"
    )

    return (
        orders_with_regions.groupBy("region")
        .agg(
            F.round(
                F.sum("order_revenue"), 2
            ).alias("total_revenue"),
            F.countDistinct("order_id")
             .alias("completed_order_count")
        )
    )


def build_category_revenue(
    orders: DataFrame,
    items: DataFrame,
    products: DataFrame
) -> DataFrame:
    """Recognized revenue grouped by product category."""

    completed = orders.filter(
        F.col("status") == "Completed"
    ).select("order_id")

    data = (
        items.join(completed, "order_id", "inner")
        .join(
            products.select("product_id", "category"),
            "product_id",
            "inner"
        )
    )

    data = data.withColumn(
        "item_revenue",
        F.col("quantity")
        * F.col("unit_price")
        * (
            F.lit(1).cast("decimal(10,2)")
            - F.col("discount_pct")
            / F.lit(100).cast("decimal(10,2)")
        )
    )

    return data.groupBy("category").agg(
        F.round(
            F.sum("item_revenue"), 2
        ).alias("total_revenue")
    )
