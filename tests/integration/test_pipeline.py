
from datetime import date
from decimal import Decimal

from pyspark.sql import types as T

from retailOps.gold import (
    build_order_revenue,
    build_daily_revenue,
    build_region_revenue,
    build_category_revenue,
)


def test_gold_pipeline_end_to_end(spark):
    # Arrange: create sample orders
    orders_schema = T.StructType([
        T.StructField("order_id", T.IntegerType()),
        T.StructField("order_date", T.DateType()),
        T.StructField("store_id", T.IntegerType()),
        T.StructField("status", T.StringType()),
    ])

    orders = spark.createDataFrame(
        [
            (101, date(2026, 12, 1), 1, "Completed"),
            (102, date(2026, 12, 1), 1, "Completed"),
            (103, date(2026, 12, 1), 2, "Cancelled"),
        ],
        orders_schema,
    )

    # Arrange: create order items
    items_schema = T.StructType([
        T.StructField("order_id", T.IntegerType()),
        T.StructField("product_id", T.IntegerType()),
        T.StructField("quantity", T.IntegerType()),
        T.StructField("unit_price", T.DecimalType(18, 2)),
        T.StructField("discount_pct", T.DecimalType(10, 2)),
    ])

    items = spark.createDataFrame(
        [
            (101, 10, 2, Decimal("500.00"), Decimal("10.00")),
            (102, 20, 1, Decimal("200.00"), Decimal("0.00")),
            (103, 10, 1, Decimal("1000.00"), Decimal("0.00")),
        ],
        items_schema,
    )

    stores = spark.createDataFrame(
        [
            (1, "North"),
            (2, "South"),
        ],
        ["store_id", "region"],
    )

    products = spark.createDataFrame(
        [
            (10, "Electronics"),
            (20, "Clothing"),
        ],
        ["product_id", "category"],
    )

    # Act: execute Gold transformations together
    order_revenue = build_order_revenue(orders, items)

    daily = build_daily_revenue(order_revenue)
    regional = build_region_revenue(order_revenue, stores)
    category = build_category_revenue(orders, items, products)

    # Assert: cancelled orders must not contribute
    order_results = {
        row.order_id: row.order_revenue
        for row in order_revenue.collect()
    }

    assert set(order_results) == {101, 102}
    assert order_results[101] == Decimal("900.00")
    assert order_results[102] == Decimal("200.00")

    # Assert: daily revenue and AOV
    daily_result = daily.collect()

    assert len(daily_result) == 1
    assert daily_result[0].total_revenue == Decimal("1100.00")
    assert daily_result[0].completed_order_count == 2
    assert daily_result[0].average_order_value == Decimal("550.00")

    # Assert: revenue by region
    region_results = {
        row.region: row.total_revenue
        for row in regional.collect()
    }

    assert region_results == {
        "North": Decimal("1100.00")
    }

    # Assert: revenue by product category
    category_results = {
        row.category: row.total_revenue
        for row in category.collect()
    }

    assert category_results == {
        "Electronics": Decimal("900.00"),
        "Clothing": Decimal("200.00"),
    }
