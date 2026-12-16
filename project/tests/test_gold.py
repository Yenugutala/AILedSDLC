"""
Gold layer tests — net_settlement_amount column validation.

Runs against live Databricks via databricks-connect (or a pre-configured SparkSession).
Target table: statestreet.g_statestreet.securities_master
"""

import pytest

# ---------------------------------------------------------------------------
# Session-scoped SparkSession — tries databricks-connect first, falls back
# to a local Spark session so the file is importable in CI without credentials.
# ---------------------------------------------------------------------------

@pytest.fixture(scope="session")
def spark():
    try:
        from databricks.connect import DatabricksSession
        return DatabricksSession.builder.getOrCreate()
    except Exception:
        from pyspark.sql import SparkSession
        return (
            SparkSession.builder
            .master("local[1]")
            .appName("gold-tests")
            .getOrCreate()
        )


GOLD_TABLE = "statestreet.g_statestreet.securities_master"


# ---------------------------------------------------------------------------
# Test 1 — column exists in the Gold table schema
# ---------------------------------------------------------------------------

def test_net_settlement_amount_column_exists(spark):
    """
    net_settlement_amount must be present in securities_master schema.
    Fails immediately if the column was never added to the Gold DDL.
    """
    df = spark.table(GOLD_TABLE)
    assert "net_settlement_amount" in df.columns, (
        f"Column 'net_settlement_amount' is missing from {GOLD_TABLE}. "
        f"Found columns: {df.columns}"
    )


# ---------------------------------------------------------------------------
# Test 2 — column is non-null for BOND and MUNI rows that have a coupon rate
# ---------------------------------------------------------------------------

def test_net_settlement_amount_non_null_for_bonds_with_coupon(spark):
    """
    For DEBT rows whose sub_type is BOND or MUNI and where current_face_value
    and latest_coupon_rate are both populated, net_settlement_amount must be
    non-null.  These are the only rows the formula applies to; all others
    (EQUITY, FUND, DERIVATIVE, RIGHT) are expected to be NULL.
    """
    from pyspark.sql import functions as F

    eligible_rows = (
        spark.table(GOLD_TABLE)
        .filter(
            (F.col("type") == "DEBT")
            & F.col("sub_type").isin("BOND", "MUNI")
            & F.col("current_face_value").isNotNull()
            & F.col("latest_coupon_rate").isNotNull()
        )
    )

    total = eligible_rows.count()
    assert total > 0, (
        "No BOND/MUNI rows with both current_face_value and latest_coupon_rate "
        f"found in {GOLD_TABLE}. Cannot validate net_settlement_amount."
    )

    nulls = eligible_rows.filter(F.col("net_settlement_amount").isNull()).count()
    assert nulls == 0, (
        f"{nulls} of {total} eligible BOND/MUNI rows have NULL net_settlement_amount "
        f"in {GOLD_TABLE}. Expected 0 nulls for rows where the formula inputs are present."
    )
