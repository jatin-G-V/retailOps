
from decimal import Decimal

from retailOps.silver import clean_table, validate_table


def test_product_cleaning(spark):
    # Raw Bronze data: all fields are strings
    df = spark.createDataFrame(
        [
            ("P001", " Laptop ", "1500.50", "true"),
        ],
        ["product_id", "product_name", "list_price", "is_active"],
    )

    result = clean_table(df, "products")
    row = result.first()

    assert row["product_name"] == "Laptop"
    assert row["list_price"] == Decimal("1500.50")
    assert row["is_active"] is True


def test_invalid_product_price(spark):
    df = spark.createDataFrame(
        [
            ("P001", "Laptop", "1500", "true"),
            ("P002", "Mouse", "-50", "true"),
            ("P003", "Keyboard", "abc", "true"),
        ],
        ["product_id", "product_name", "list_price", "is_active"],
    )

    cleaned = clean_table(df, "products")
    valid, rejected = validate_table(cleaned, "products")

    assert valid.count() == 1
    assert rejected.count() == 2

    reasons = [
        row["reject_reason"]
        for row in rejected.collect()
    ]
    assert all("invalid list_price" in r for r in reasons)


def test_invalid_order_item_quantity(spark):
    df = spark.createDataFrame(
        [
            ("I001", "O001", "P001", "2", "100", "10"),
            ("I002", "O001", "P001", "-3", "100", "10"),
            ("I003", "O001", "P001", "abc", "100", "10"),
        ],
        [
            "order_item_id", "order_id", "product_id",
            "quantity", "unit_price", "discount_pct"
        ],
    )

    cleaned = clean_table(df, "order_items")
    valid, rejected = validate_table(cleaned, "order_items")

    assert valid.count() == 1
    assert rejected.count() == 2


def test_foreign_key_validation(spark):
    # Only P001 is a known product
    products = spark.createDataFrame(
        [("P001",)],
        ["product_id"],
    )

    orders = spark.createDataFrame(
        [("O001",)],
        ["order_id"],
    )

    items = spark.createDataFrame(
        [
            ("I001", "O001", "P001", "2", "100", "0"),
            ("I002", "O001", "P999", "1", "100", "0"),
        ],
        [
            "order_item_id", "order_id", "product_id",
            "quantity", "unit_price", "discount_pct"
        ],
    )

    cleaned = clean_table(items, "order_items")

    valid, rejected = validate_table(
        cleaned,
        "order_items",
        references={
            "order_id": orders,
            "product_id": products,
        },
    )

    assert valid.count() == 1
    assert rejected.count() == 1
    assert "unknown product_id" in rejected.first()["reject_reason"]
