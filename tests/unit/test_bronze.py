
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType

from retailOps.bronze import read_csv, add_ingestion_metadata


def test_read_csv(spark, tmp_path):
    csv_file = tmp_path / "customers.csv"

    csv_file.write_text(
        "customer_id,name\n"
        "1,Rahul\n"
        "2,Aman\n"
    )

    df = read_csv(spark, str(csv_file))

    assert df.count() == 2
    assert df.columns == ["customer_id", "name"]
    assert isinstance(
        df.schema["customer_id"].dataType,
        StringType
    )


def test_ingestion_metadata(spark, tmp_path):
    csv_file = tmp_path / "orders.csv"

    csv_file.write_text(
        "order_id,amount\n"
        "101,500\n"
    )

    df = read_csv(spark, str(csv_file))

    result = add_ingestion_metadata(
        df,
        batch_id="batch_01"
    )

    assert result.count() == 1
    assert result.first()["batch_id"] == "batch_01"
    assert "source_file" in result.columns
    assert "ingested_at" in result.columns
    assert result.first()["source_file"].endswith("orders.csv")
