"""
Gold layer tests — net_settlement_amount column validation.

Runs against a live Databricks workspace via databricks-connect.
Requires DATABRICKS_HOST and DATABRICKS_TOKEN (or .databrickscfg) to be set.

Usage:
    pytest tests/test_gold.py -v
"""

import pytest

# ---------------------------------------------------------------------------
# Session-scoped SparkSession — prefer databricks.connect; fall back to local
# ---------------------------------------------------------------------------
@pytest.fixture(scope="session")
def spark():
    try:
        from databricks.connect import DatabricksSession
        session = DatabricksSession.builder.getOrCreate()
    except ImportError:
        from pyspark.sql import SparkSession
        session = (
            SparkSession.builder
            .master("local[2]")
            .appName("gold-tests")
            .getOrCreate()
        )
    yield session
    session.stop()


GOLD_TABLE = "statestreet.g_statestreet.securities_master"

# ---------------------------------------------------------------------------
# Test 1 — column exists in schema
# ---------------------------------------------------------------------------
def test_net_settlement_amount_column_exists(spark):
    """
    net_settlement_amount must be present in the securities_master schema.

    Validates that the Developer Agent wrote the column to the Gold DDL and
    the table has been deployed/refreshed in Databricks.
    """
    df = spark.table(GOLD_TABLE)
    column_names = [field.name for field in df.schema.fields]

    assert "net_settlement_amount" in column_names, (
        f"Column 'net_settlement_amount' not found in {GOLD_TABLE}. "
        f"Found columns: {column_names}"
    )


# ---------------------------------------------------------------------------
# Test 2 — non-null values for applicable security types (BOND, MUNI)
# ---------------------------------------------------------------------------
def test_net_settlement_amount_non_null_for_bonds(spark):
    """
    For BOND and MUNI securities where current_face_value and coupon_rate are
    both populated, net_settlement_amount must be non-null.

    The proxy formula is: current_face_value × (1 + coupon_rate).
    Rows that genuinely lack face value or coupon data may remain NULL — this
    test only asserts that at least one qualifying row carries a non-null result,
    confirming the formula executes correctly end-to-end.
    """
    from pyspark.sql import functions as F

    qualifying_rows_with_nulls = (
        spark.table(GOLD_TABLE)
        .filter(
            (F.col("type") == "DEBT")
            & (F.col("sub_type").isin("BOND", "MUNI"))
            & F.col("current_face_value").isNotNull()
            & F.col("latest_coupon_rate").isNotNull()
            & F.col("net_settlement_amount").isNull()
        )
        .count()
    )

    at_least_one_populated = (
        spark.table(GOLD_TABLE)
        .filter(
            (F.col("type") == "DEBT")
            & (F.col("sub_type").isin("BOND", "MUNI"))
            & F.col("net_settlement_amount").isNotNull()
        )
        .count()
    )

    assert qualifying_rows_with_nulls == 0, (
        f"{qualifying_rows_with_nulls} BOND/MUNI row(s) have both current_face_value "
        f"and latest_coupon_rate populated but net_settlement_amount is NULL. "
        f"Check the CASE expression in 05_gold_build.sql."
    )

    assert at_least_one_populated > 0, (
        f"No BOND or MUNI rows have a non-null net_settlement_amount in {GOLD_TABLE}. "
        f"Verify that the Silver bond and coupon tables contain data and that "
        f"05_gold_build.sql was redeployed after the column was added."
    )
