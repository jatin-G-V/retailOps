# Databricks notebook source

dbutils.widgets.text("rejected_count", "0")

rejected_count = int(
    dbutils.widgets.get("rejected_count")
)

raise RuntimeError(
    f"RetailOps data quality check failed. "
    f"{rejected_count} rejected records found. "
    "Gold publication was blocked."
)
