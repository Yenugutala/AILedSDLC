# tests/test_gold.py
"""
Gold layer tests — net_settlement_amount column validation.
Runs against live Databricks (databricks.connect) or a local SparkSession fallback.
"""
import pytest

GOLD_TABLE = "statestreet.g_statestreet.securities_master"
TARGET_COLUMN = "net_settlement_amount"
APPLICABLE_TYPES = ("BOND", "MUNI")          # sub_types where the column must be non-null


# ---------------------------------------------------------------------------
# Session-scoped SparkSession — tries databricks.connect first, falls back
# to a local session so the file is importable in CI without a live cluster.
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


# ---------------------------------------------------------------------------
# Test 1 — Column exists in the Gold table schema
# ---------------------------------------------------------------------------
def test_net_settlement_amount_column_exists(spark):
    """
    net_settlement_amount must be present in securities_master schema.
    Validates that the Developer Agent wrote the column to the Gold DDL
    and the Gold job ran successfully in Databricks.
    """
    df = spark.table(GOLD_TABLE)
    assert TARGET_COLUMN in df.columns, (
        f"Column '{TARGET_COLUMN}' not found in {GOLD_TABLE}. "
        f"Columns present: {df.columns}"
    )


# ---------------------------------------------------------------------------
# Test 2 — Column produces non-null values for BOND and MUNI sub_types
# ---------------------------------------------------------------------------
def test_net_settlement_amount_non_null_for_debt_securities(spark):
    """
    net_settlement_amount must be non-null for every BOND and MUNI row
    that has both current_face_value and a latest_coupon_rate available.

    Rows where current_face_value IS NULL or coupon_rate IS NULL legitimately
    produce NULL — those are excluded from the assertion.
    """
    df = spark.table(GOLD_TABLE)

    # Rows that have all inputs → result MUST be non-null
    eligible = (
        df.filter(
            f"sub_type IN {APPLICABLE_TYPES} "
            f"AND current_face_value IS NOT NULL "
            f"AND latest_coupon_rate IS NOT NULL"
        )
    )
    total_eligible = eligible.count()
    null_results = eligible.filter(f"{TARGET_COLUMN} IS NULL").count()

    assert total_eligible > 0, (
        f"No BOND/MUNI rows with non-null current_face_value and latest_coupon_rate "
        f"found in {GOLD_TABLE}. Cannot validate {TARGET_COLUMN}."
    )
    assert null_results == 0, (
        f"{null_results}/{total_eligible} eligible BOND/MUNI rows have "
        f"NULL {TARGET_COLUMN} despite non-null inputs. "
        f"Check the formula: current_face_value * (1.0 + latest_coupon_rate)."
    )
