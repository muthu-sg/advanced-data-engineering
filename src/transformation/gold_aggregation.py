"""Automation-ready Gold batch full-refresh aggregation module.

Reads a single version-pinned Delta snapshot of
``silver_streaming_orders``, performs preflight source and target validations,
computes the three Gold analytics aggregations from ``11_gold_streaming.ipynb``
(cells C19-C25), and overwrites each existing Gold Delta table exactly once.

Importing this module does not create a ``SparkSession``, load PySpark or Delta
libraries, execute SQL statements, or modify any Delta tables.

Note:
    The incremental CDF Gold pipeline (``gold_cdf_product_sales``) is
    intentionally excluded from this module.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from src.config import PipelineConfig

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.types import StructType

logger = logging.getLogger(__name__)

# Required Silver source columns and permitted Delta/Spark data types
_GROUP_KEY_COLUMNS: tuple[str, ...] = ("product", "city", "payment_method")
_INTEGER_TYPES: frozenset[str] = frozenset({"tinyint", "smallint", "int", "bigint"})
_NUMERIC_DOUBLE_TYPES: frozenset[str] = frozenset({"double"})
_UNSUPPORTED_COUNT_KEY_PREFIXES: tuple[str, ...] = ("array<", "map<", "struct<")

# Expected final Gold table schemas (column_name -> lowercase simpleString type)
_EXPECTED_PRODUCT_SCHEMA: dict[str, str] = {
    "product": "string",
    "total_quantity_sold": "bigint",
    "total_revenue": "double",
    "total_orders": "bigint",
    "average_price": "double",
}

_EXPECTED_CITY_SCHEMA: dict[str, str] = {
    "city": "string",
    "total_quantity_sold": "bigint",
    "total_revenue": "double",
    "total_orders": "bigint",
    "average_order_value": "double",
}

_EXPECTED_PAYMENT_SCHEMA: dict[str, str] = {
    "payment_method": "string",
    "total_revenue": "double",
    "total_orders": "bigint",
}


def compute_product_sales(silver_df: DataFrame) -> DataFrame:
    """Compute product-level Gold sales metrics matching notebook 11 cell C20.

    Preserves the unweighted average unit price calculation
    (``round(avg(price), 2)``) and uses ``count(order_id)`` rather than
    ``countDistinct(order_id)``.

    Args:
        silver_df: Version-pinned Silver orders DataFrame.

    Returns:
        Aggregated product sales DataFrame ordered by ``total_revenue`` desc.
    """
    from pyspark.sql.functions import (
        avg as spark_avg,
        count as spark_count,
        desc,
        round as spark_round,
        sum as spark_sum,
    )

    return (
        silver_df
        .groupBy("product")
        .agg(
            spark_sum("quantity").alias("total_quantity_sold"),
            spark_sum("total_amount").alias("total_revenue"),
            spark_count("order_id").alias("total_orders"),
            spark_round(spark_avg("price"), 2).alias("average_price"),
        )
        .orderBy(desc("total_revenue"))
    )


def compute_city_sales(silver_df: DataFrame) -> DataFrame:
    """Compute city-level Gold sales metrics matching notebook 11 cell C22.

    Args:
        silver_df: Version-pinned Silver orders DataFrame.

    Returns:
        Aggregated city sales DataFrame ordered by ``total_revenue`` desc.
    """
    from pyspark.sql.functions import (
        avg as spark_avg,
        count as spark_count,
        desc,
        round as spark_round,
        sum as spark_sum,
    )

    return (
        silver_df
        .groupBy("city")
        .agg(
            spark_sum("quantity").alias("total_quantity_sold"),
            spark_sum("total_amount").alias("total_revenue"),
            spark_count("order_id").alias("total_orders"),
            spark_round(spark_avg("total_amount"), 2).alias("average_order_value"),
        )
        .orderBy(desc("total_revenue"))
    )


def compute_payment_sales(silver_df: DataFrame) -> DataFrame:
    """Compute payment-method Gold sales metrics matching notebook 11 cell C24.

    Args:
        silver_df: Version-pinned Silver orders DataFrame.

    Returns:
        Aggregated payment sales DataFrame ordered by ``total_revenue`` desc.
    """
    from pyspark.sql.functions import (
        count as spark_count,
        desc,
        sum as spark_sum,
    )

    return (
        silver_df
        .groupBy("payment_method")
        .agg(
            spark_sum("total_amount").alias("total_revenue"),
            spark_count("order_id").alias("total_orders"),
        )
        .orderBy(desc("total_revenue"))
    )


def write_gold_table(df: DataFrame, target_table: str) -> None:
    """Overwrite an existing Gold Delta table with one full-refresh commit.

    Preserves the existing Delta table schema (no ``overwriteSchema``,
    ``mergeSchema``, or DDL statements). Each invocation creates a new Delta
    commit version even if aggregated business values are unchanged.

    Args:
        df: Aggregated Gold DataFrame to write.
        target_table: Fully qualified Unity Catalog Delta table name.

    Raises:
        ValueError: If ``target_table`` is empty or not a string.
        Exception: Re-raises any Delta write exception after logging.
    """
    if not isinstance(target_table, str) or not target_table.strip():
        raise ValueError("target_table must be a non-empty string.")

    cleaned_target = target_table.strip()
    logger.info("Starting Gold Delta overwrite | target=%s", cleaned_target)
    try:
        (
            df.write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(cleaned_target)
        )
        logger.info("Completed Gold Delta overwrite | target=%s", cleaned_target)
    except Exception:
        logger.exception("Failed Gold Delta overwrite | target=%s", cleaned_target)
        raise


def _schema_to_type_map(schema: StructType) -> dict[str, str]:
    """Convert a Spark ``StructType`` into a lowercase ``{name: simple_type}`` map."""
    return {
        field.name: field.dataType.simpleString().lower()
        for field in schema.fields
    }


def _get_latest_delta_version(spark: SparkSession, table_name: str) -> int:
    """Return the latest committed Delta version for ``table_name``."""
    history_df = spark.sql(f"DESCRIBE HISTORY {table_name}")
    row = history_df.selectExpr("MAX(version) AS latest_version").first()
    if row is None or row["latest_version"] is None:
        raise RuntimeError(
            f"Unable to determine latest Delta version for table {table_name!r}."
        )
    return int(row["latest_version"])


def _verify_delta_table(spark: SparkSession, table_name: str, role: str) -> None:
    """Ensure ``table_name`` exists and uses Delta format."""
    if not spark.catalog.tableExists(table_name):
        raise RuntimeError(
            f"{role} table {table_name!r} does not exist. "
            "This module will not create missing tables automatically."
        )

    detail_row = spark.sql(f"DESCRIBE DETAIL {table_name}").select("format").first()
    table_format = (
        str(detail_row["format"]).lower()
        if detail_row is not None and detail_row["format"] is not None
        else "unknown"
    )
    if table_format != "delta":
        raise RuntimeError(
            f"{role} table {table_name!r} must use Delta format, found {table_format!r}."
        )


def _validate_source_schema(silver_df: DataFrame, source_table: str) -> None:
    """Validate required Silver columns and data types for Gold aggregations."""
    actual_types = _schema_to_type_map(silver_df.schema)
    required_cols = (
        "order_id",
        "product",
        "city",
        "payment_method",
        "quantity",
        "price",
        "total_amount",
    )
    missing = [col_name for col_name in required_cols if col_name not in actual_types]
    if missing:
        raise RuntimeError(
            f"Silver source table {source_table!r} is missing required column(s): {missing}."
        )

    errors: list[str] = []

    for group_col in _GROUP_KEY_COLUMNS:
        if actual_types[group_col] != "string":
            errors.append(
                f"{group_col}: expected 'string', got {actual_types[group_col]!r}"
            )

    if actual_types["quantity"] not in _INTEGER_TYPES:
        errors.append(
            f"quantity: expected integer type in {sorted(_INTEGER_TYPES)}, "
            f"got {actual_types['quantity']!r}"
        )

    for numeric_col in ("price", "total_amount"):
        if actual_types[numeric_col] not in _NUMERIC_DOUBLE_TYPES:
            errors.append(
                f"{numeric_col}: expected 'double', got {actual_types[numeric_col]!r}"
            )

    order_id_type = actual_types["order_id"]
    if order_id_type in {"void", "null"} or order_id_type.startswith(
        _UNSUPPORTED_COUNT_KEY_PREFIXES
    ):
        errors.append(
            f"order_id: expected scalar key type for count(order_id), got {order_id_type!r}"
        )

    if errors:
        raise RuntimeError(
            f"Silver source table {source_table!r} has incompatible schema for "
            f"Gold aggregations: {'; '.join(errors)}."
        )


def _warn_on_null_group_keys(silver_df: DataFrame, source_table: str) -> None:
    """Log warnings when group-by columns contain NULL values without dropping rows."""
    from pyspark.sql.functions import col, sum as spark_sum, when

    null_checks = [
        spark_sum(when(col(name).isNull(), 1).otherwise(0)).alias(name)
        for name in _GROUP_KEY_COLUMNS
    ]
    row = silver_df.agg(*null_checks).first()
    if row is None:
        return

    for name in _GROUP_KEY_COLUMNS:
        null_count = int(row[name] or 0)
        if null_count > 0:
            logger.warning(
                "Source table %s contains %d NULL value(s) in group key %r; "
                "existing NULL grouping behavior is preserved.",
                source_table,
                null_count,
                name,
            )


def _compare_schema_maps(
    actual: dict[str, str],
    expected: dict[str, str],
    context: str,
) -> None:
    """Compare column name/type mappings independent of physical column order."""
    missing = sorted(set(expected).difference(actual))
    extra = sorted(set(actual).difference(expected))
    mismatched = sorted(
        f"{name} (expected {expected[name]!r}, actual {actual[name]!r})"
        for name in set(expected).intersection(actual)
        if expected[name] != actual[name]
    )

    if missing or extra or mismatched:
        details: list[str] = []
        if missing:
            details.append(f"missing={missing}")
        if extra:
            details.append(f"extra={extra}")
        if mismatched:
            details.append(f"type_mismatch={mismatched}")
        raise RuntimeError(
            f"Incompatible schema for {context}: {'; '.join(details)}."
        )


def _validate_gold_target(
    spark: SparkSession,
    computed_df: DataFrame,
    expected_schema: dict[str, str],
    target_table: str,
) -> None:
    """Validate that a Gold target exists, is Delta, and matches the expected schema."""
    _verify_delta_table(spark, target_table, role="Gold target")

    computed_schema = _schema_to_type_map(computed_df.schema)
    _compare_schema_maps(
        actual=computed_schema,
        expected=expected_schema,
        context=f"computed DataFrame for {target_table}",
    )

    target_schema = _schema_to_type_map(spark.table(target_table).schema)
    _compare_schema_maps(
        actual=target_schema,
        expected=computed_schema,
        context=f"existing Delta target table {target_table}",
    )


def run_gold_aggregations(spark: SparkSession, config: PipelineConfig) -> None:
    """Refresh all three Gold sales tables from one consistent Silver snapshot.

    Performs full preflight validation (source existence, Delta version pinning,
    source schema, non-empty source check, NULL group-key warnings, and target
    existence/format/schema checks) **before** executing the first Gold write.

    Each Gold table overwrite is an independent Delta transaction; this function
    does **not** provide atomic multi-table commits. If a write fails partway
    through, the failed target and already-completed targets are logged before
    re-raising so Lakeflow Jobs can retry the full task. Retries may create new
    Delta versions even when aggregated business values remain unchanged.

    Args:
        spark: Active Databricks or PySpark ``SparkSession``.
        config: Validated ``PipelineConfig`` supplying Silver and Gold table
            names.

    Raises:
        ValueError: If ``spark`` is ``None``.
        TypeError: If ``config`` is not a ``PipelineConfig`` instance.
        RuntimeError: If source/target tables are missing, non-Delta, empty, or
            have incompatible schemas.
        Exception: Re-raises any read, validation, or write exception after
            logging.
    """
    if spark is None:
        raise ValueError("An active SparkSession must be provided as 'spark'.")
    if not isinstance(config, PipelineConfig):
        raise TypeError(
            f"config must be a PipelineConfig instance, got {type(config).__name__}."
        )

    source_table = config.silver_streaming_orders
    product_table = config.gold_streaming_product_sales
    city_table = config.gold_streaming_city_sales
    payment_table = config.gold_streaming_payment_sales

    completed_targets: list[str] = []
    current_target: str | None = None

    logger.info(
        "Starting Gold aggregation pipeline | source=%s | targets=[%s, %s, %s]",
        source_table,
        product_table,
        city_table,
        payment_table,
    )

    try:
        # 1. Verify Silver source exists and pin to its latest committed Delta version
        _verify_delta_table(spark, source_table, role="Silver source")
        source_version = _get_latest_delta_version(spark, source_table)
        logger.info(
            "Selected Silver source snapshot | source=%s | version=%d",
            source_table,
            source_version,
        )

        silver_df = (
            spark.read
            .format("delta")
            .option("versionAsOf", source_version)
            .table(source_table)
        )

        # 2. Validate source schema, non-empty snapshot, and NULL group keys
        _validate_source_schema(silver_df, source_table)

        source_row_count = silver_df.count()
        if source_row_count == 0:
            raise RuntimeError(
                f"Silver source table {source_table!r} at version {source_version} "
                "is empty. Aborting before any Gold table overwrite."
            )
        logger.info(
            "Silver snapshot validated | source=%s | version=%d | row_count=%d",
            source_table,
            source_version,
            source_row_count,
        )
        _warn_on_null_group_keys(silver_df, source_table)

        # 3. Compute all three aggregations from the single pinned Silver snapshot
        gold_plans = [
            (product_table, compute_product_sales(silver_df), _EXPECTED_PRODUCT_SCHEMA),
            (city_table, compute_city_sales(silver_df), _EXPECTED_CITY_SCHEMA),
            (payment_table, compute_payment_sales(silver_df), _EXPECTED_PAYMENT_SCHEMA),
        ]

        # 4. Run target existence, Delta format, and schema checks before any overwrite
        for target_table, agg_df, expected_schema in gold_plans:
            _validate_gold_target(spark, agg_df, expected_schema, target_table)

        logger.info("All Gold preflight checks passed; starting table overwrites.")

        # 5. Write each Gold table exactly once (independent Delta transactions)
        for target_table, agg_df, _ in gold_plans:
            current_target = target_table
            write_gold_table(agg_df, target_table)
            completed_targets.append(target_table)

        current_target = None
        logger.info(
            "Gold aggregation pipeline completed | source=%s | version=%d | "
            "completed_targets=%s",
            source_table,
            source_version,
            completed_targets,
        )
    except Exception:
        if current_target is not None:
            logger.exception(
                "Gold aggregation pipeline failed during target write | "
                "failed_target=%s | completed_targets=%s",
                current_target,
                completed_targets,
            )
        else:
            logger.exception(
                "Gold aggregation pipeline failed during preflight validation | "
                "source=%s | completed_targets=%s",
                source_table,
                completed_targets,
            )
        raise
