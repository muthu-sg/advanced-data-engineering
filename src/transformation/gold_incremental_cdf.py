
"""
Automation-ready Gold incremental Change Data Feed pipeline.

Architecture:
    CDF -> Affected products -> Pinned Silver snapshot
        -> Authoritative aggregation -> Delta MERGE -> Checkpoint

Retry safety:
    Replaces affected product totals rather than adding deltas.
    Supports serialized retries without double counting.

Limitations:
    Gold MERGE and checkpoint advancement are separate transactions.
    Concurrent executions are not supported.
"""

from __future__ import annotations

import logging
import re
from typing import TYPE_CHECKING

from src.config import PipelineConfig

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


logger = logging.getLogger(__name__)

PIPELINE_NAME = "gold_cdf_product_sales"

VALID_CHANGE_TYPES = (
    "insert",
    "update_preimage",
    "update_postimage",
    "delete",
)

GOLD_SCHEMA = {
    "product": "string",
    "total_quantity_sold": "bigint",
    "total_revenue": "double",
    "total_orders": "bigint",
}

CHECKPOINT_SCHEMA = {
    "pipeline_name": "string",
    "last_processed_version": "bigint",
    "updated_at": "timestamp",
}


# ============================================================
# 1. INTERNAL VALIDATION HELPERS
# ============================================================

def _validate_table_name(table_name: str) -> str:
    """Validate a three-part Unity Catalog table identifier."""

    if not isinstance(table_name, str):
        raise TypeError("Table name must be a string.")

    pattern = (
        r"[A-Za-z_][A-Za-z0-9_]*"
        r"\.[A-Za-z_][A-Za-z0-9_]*"
        r"\.[A-Za-z_][A-Za-z0-9_]*"
    )

    if not re.fullmatch(pattern, table_name):
        raise ValueError(
            f"Invalid Unity Catalog table name: {table_name!r}"
        )

    return table_name


def _validate_version(version: int, name: str) -> None:
    """Require a non-negative integer Delta version."""

    if (
        isinstance(version, bool)
        or not isinstance(version, int)
        or version < 0
    ):
        raise ValueError(
            f"{name} must be a non-negative integer. "
            f"Received: {version!r}"
        )


def _validate_pipeline_name(pipeline_name: str) -> None:
    """Validate the checkpoint pipeline identifier."""

    if (
        not isinstance(pipeline_name, str)
        or not pipeline_name.strip()
    ):
        raise ValueError("Pipeline name must not be empty.")


def _verify_delta_table(
    spark: SparkSession,
    table_name: str,
) -> None:
    """Require an existing Delta table."""

    _validate_table_name(table_name)

    if not spark.catalog.tableExists(table_name):
        raise RuntimeError(
            f"Required table does not exist: {table_name}"
        )

    detail = (
        spark.sql(f"DESCRIBE DETAIL {table_name}")
        .select("format")
        .first()
    )

    if detail is None or detail["format"] != "delta":
        raise RuntimeError(
            f"Table must use Delta format: {table_name}"
        )


def _validate_exact_schema(
    df: DataFrame,
    expected_schema: dict,
    table_name: str,
) -> None:
    """Compare schemas by column name and data type."""

    actual_schema = dict(df.dtypes)

    if actual_schema != expected_schema:
        raise RuntimeError(
            f"Schema mismatch for {table_name}. "
            f"Expected: {expected_schema}. "
            f"Actual: {actual_schema}."
        )


def _validate_source_schema(df: DataFrame) -> None:
    """Validate columns required for product aggregation."""

    schema = dict(df.dtypes)

    required_columns = {
        "product",
        "quantity",
        "total_amount",
    }

    missing_columns = required_columns - set(schema)

    if missing_columns:
        raise RuntimeError(
            f"Missing Silver columns: {sorted(missing_columns)}"
        )

    if schema["product"] != "string":
        raise RuntimeError("Silver product must be string.")

    if schema["quantity"] not in (
        "tinyint",
        "smallint",
        "int",
        "bigint",
    ):
        raise RuntimeError(
            "Silver quantity must have an integral data type."
        )

    if schema["total_amount"] != "double":
        raise RuntimeError(
            "Silver total_amount must have double data type."
        )


def _get_latest_delta_version(
    spark: SparkSession,
    table_name: str,
) -> int:
    """Determine the latest Delta table version."""

    from pyspark.sql import functions as F

    _validate_table_name(table_name)

    result = (
        spark.sql(f"DESCRIBE HISTORY {table_name}")
        .agg(F.max("version").alias("latest_version"))
        .first()
    )

    if result is None:
        raise RuntimeError(
            f"Cannot determine Delta version: {table_name}"
        )

    version = result["latest_version"]

    _validate_version(version, "latest_version")

    return version


def _verify_cdf_enabled(
    spark: SparkSession,
    source_table: str,
) -> None:
    """Require Change Data Feed to be enabled."""

    _validate_table_name(source_table)

    detail = (
        spark.sql(f"DESCRIBE DETAIL {source_table}")
        .select("properties")
        .first()
    )

    properties = detail["properties"] or {}

    enabled = str(
        properties.get("delta.enableChangeDataFeed", "false")
    ).lower()

    if enabled != "true":
        raise RuntimeError(
            f"Change Data Feed is not enabled on {source_table}."
        )


def _verify_unique_gold_products(df: DataFrame) -> None:
    """Reject duplicate product keys, including NULL keys."""

    from pyspark.sql import functions as F

    duplicate_groups = (
        df.groupBy("product")
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )

    if duplicate_groups:
        raise RuntimeError(
            "Gold CDF table contains duplicate product keys. "
            "Manual investigation is required."
        )


# ============================================================
# 2. CHECKPOINT MANAGEMENT
# ============================================================

def get_checkpoint_version(
    spark: SparkSession,
    checkpoint_table: str,
    pipeline_name: str = PIPELINE_NAME,
) -> int:
    """Read exactly one valid checkpoint row."""

    from pyspark.sql import functions as F

    _validate_table_name(checkpoint_table)
    _validate_pipeline_name(pipeline_name)

    rows = (
        spark.table(checkpoint_table)
        .filter(F.col("pipeline_name") == pipeline_name)
        .select("last_processed_version")
        .limit(2)
        .collect()
    )

    if not rows:
        raise RuntimeError(
            f"Missing checkpoint for pipeline {pipeline_name!r}. "
            "Perform controlled checkpoint initialization."
        )

    if len(rows) != 1:
        raise RuntimeError(
            f"Duplicate checkpoint rows for {pipeline_name!r}. "
            "Manual checkpoint repair is required."
        )

    version = rows[0]["last_processed_version"]

    _validate_version(version, "last_processed_version")

    return version


def update_checkpoint_version(
    spark: SparkSession,
    checkpoint_table: str,
    expected_previous_version: int,
    new_version: int,
    pipeline_name: str = PIPELINE_NAME,
) -> None:
    """Advance an existing checkpoint using a guarded update."""

    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    _validate_table_name(checkpoint_table)
    _validate_pipeline_name(pipeline_name)

    _validate_version(
        expected_previous_version,
        "expected_previous_version",
    )

    _validate_version(new_version, "new_version")

    if new_version <= expected_previous_version:
        raise ValueError(
            "New checkpoint must exceed the previous version."
        )

    current_version = get_checkpoint_version(
        spark,
        checkpoint_table,
        pipeline_name,
    )

    if current_version != expected_previous_version:
        raise RuntimeError(
            "Checkpoint changed before advancement. "
            f"Expected {expected_previous_version}, "
            f"found {current_version}."
        )

    checkpoint_delta = DeltaTable.forName(
        spark,
        checkpoint_table,
    )

    condition = (
        (F.col("pipeline_name") == F.lit(pipeline_name))
        & (
            F.col("last_processed_version")
            == F.lit(expected_previous_version)
        )
    )

    checkpoint_delta.update(
        condition=condition,
        set={
            "last_processed_version": F.lit(new_version),
            "updated_at": F.current_timestamp(),
        },
    )

    verified_version = get_checkpoint_version(
        spark,
        checkpoint_table,
        pipeline_name,
    )

    if verified_version != new_version:
        raise RuntimeError(
            "Checkpoint advancement verification failed. "
            f"Expected {new_version}, found {verified_version}."
        )

    logger.info(
        "Checkpoint advanced | pipeline=%s | previous=%s | new=%s",
        pipeline_name,
        expected_previous_version,
        new_version,
    )


# ============================================================
# 3. CHANGE DATA FEED PROCESSING
# ============================================================

def read_cdf_changes(
    spark: SparkSession,
    source_table: str,
    start_version: int,
    end_version: int,
) -> DataFrame:
    """Read a bounded, inclusive Delta CDF version range."""

    _validate_table_name(source_table)

    _validate_version(start_version, "start_version")
    _validate_version(end_version, "end_version")

    if start_version > end_version:
        raise ValueError(
            "CDF start_version must not exceed end_version."
        )

    logger.info(
        "Reading CDF | source=%s | start=%s | end=%s",
        source_table,
        start_version,
        end_version,
    )

    try:
        return (
            spark.read
            .format("delta")
            .option("readChangeFeed", "true")
            .option("startingVersion", start_version)
            .option("endingVersion", end_version)
            .table(source_table)
        )

    except Exception:
        logger.exception(
            "Unable to read CDF range [%s, %s]. "
            "Verify CDF enablement, schema compatibility "
            "and retained Delta history.",
            start_version,
            end_version,
        )
        raise


def extract_affected_products(
    cdf_df: DataFrame,
) -> DataFrame:
    """Extract distinct products from all supported CDF events."""

    from pyspark.sql import functions as F

    required_columns = {"product", "_change_type"}

    missing_columns = required_columns - set(cdf_df.columns)

    if missing_columns:
        raise RuntimeError(
            f"Missing CDF columns: {sorted(missing_columns)}"
        )

    invalid_events = (
        cdf_df.filter(
            F.col("_change_type").isNull()
            | ~F.col("_change_type").isin(*VALID_CHANGE_TYPES)
        )
        .limit(1)
        .count()
    )

    if invalid_events:
        raise RuntimeError(
            "CDF contains unsupported or NULL change types."
        )

    return cdf_df.select("product").distinct()


# ============================================================
# 4. AFFECTED-PRODUCT RECONCILIATION
# ============================================================

def build_product_reconciliation(
    silver_snapshot_df: DataFrame,
    affected_products_df: DataFrame,
) -> DataFrame:
    """
    Recompute authoritative metrics for affected products.

    Products absent from the pinned Silver snapshot are
    marked for deletion from Gold.
    """

    from pyspark.sql import functions as F

    _validate_source_schema(silver_snapshot_df)

    affected = (
        affected_products_df
        .select("product")
        .distinct()
    )

    affected_silver = (
        silver_snapshot_df.alias("silver")
        .join(
            affected.alias("affected"),
            F.col("silver.product").eqNullSafe(
                F.col("affected.product")
            ),
            "left_semi",
        )
    )

    # Reject invalid records rather than silently dropping them.

    invalid_records = (
        affected_silver.filter(
            F.col("quantity").isNull()
            | F.col("total_amount").isNull()
            | (F.col("quantity") <= 0)
            | (F.col("total_amount") <= 0)
            | F.isnan("total_amount")
            | (
                F.abs(F.col("total_amount"))
                == float("inf")
            )
        )
        .limit(1)
        .count()
    )

    if invalid_records:
        raise RuntimeError(
            "Affected Silver records contain invalid metrics."
        )

    aggregates = (
        affected_silver
        .groupBy("product")
        .agg(
            F.sum("quantity")
            .cast("bigint")
            .alias("total_quantity_sold"),

            F.sum("total_amount")
            .cast("double")
            .alias("total_revenue"),

            F.count("*")
            .cast("bigint")
            .alias("total_orders"),
        )
    )

    # NULL-safe left join retains products that disappeared.

    reconciliation_df = (
        affected.alias("affected")
        .join(
            aggregates.alias("aggregates"),
            F.col("affected.product").eqNullSafe(
                F.col("aggregates.product")
            ),
            "left",
        )
        .select(
            F.col("affected.product").alias("product"),

            F.coalesce(
                F.col("aggregates.total_quantity_sold"),
                F.lit(0).cast("bigint"),
            ).alias("total_quantity_sold"),

            F.coalesce(
                F.col("aggregates.total_revenue"),
                F.lit(0.0).cast("double"),
            ).alias("total_revenue"),

            F.coalesce(
                F.col("aggregates.total_orders"),
                F.lit(0).cast("bigint"),
            ).alias("total_orders"),

            F.col("aggregates.total_orders")
            .isNull()
            .alias("_is_deleted"),
        )
    )

    affected_count = affected.count()

    reconciliation_count = reconciliation_df.count()

    if reconciliation_count != affected_count:
        raise RuntimeError(
            "Reconciliation row count does not match "
            "the affected product count."
        )

    _verify_unique_gold_products(reconciliation_df)

    invalid_aggregates = (
        reconciliation_df.filter(
            F.col("_is_deleted").isNull()
            | (
                ~F.col("_is_deleted")
                & (
                    F.col("total_quantity_sold").isNull()
                    | F.col("total_revenue").isNull()
                    | F.col("total_orders").isNull()
                    | (F.col("total_quantity_sold") <= 0)
                    | (F.col("total_revenue") <= 0)
                    | (F.col("total_orders") <= 0)
                    | F.isnan("total_revenue")
                    | (
                        F.abs(F.col("total_revenue"))
                        == float("inf")
                    )
                )
            )
        )
        .limit(1)
        .count()
    )

    if invalid_aggregates:
        raise RuntimeError(
            "Reconciliation contains invalid aggregates."
        )

    deleted_products = (
        reconciliation_df
        .filter(F.col("_is_deleted"))
        .count()
    )

    logger.info(
        "Reconciliation completed | affected=%s | "
        "active=%s | deleted=%s",
        affected_count,
        affected_count - deleted_products,
        deleted_products,
    )

    return reconciliation_df


# ============================================================
# 5. ATOMIC GOLD DELTA MERGE
# ============================================================

def merge_product_sales_to_gold(
    spark: SparkSession,
    reconciliation_df: DataFrame,
    target_table: str,
) -> None:
    """Apply authoritative product totals in one Delta MERGE."""

    from delta.tables import DeltaTable

    _validate_table_name(target_table)

    expected_schema = {
        **GOLD_SCHEMA,
        "_is_deleted": "boolean",
    }

    _validate_exact_schema(
        reconciliation_df,
        expected_schema,
        "product reconciliation",
    )

    _verify_unique_gold_products(reconciliation_df)

    if reconciliation_df.limit(1).count() == 0:
        logger.info("Empty reconciliation. Skipping Gold MERGE.")
        return

    target = DeltaTable.forName(spark, target_table)

    logger.info(
        "Starting Gold CDF MERGE | target=%s",
        target_table,
    )

    (
        target.alias("target")
        .merge(
            reconciliation_df.alias("source"),
            "target.product <=> source.product",
        )
        .whenMatchedDelete(
            condition="source._is_deleted = true",
        )
        .whenMatchedUpdate(
            condition="source._is_deleted = false",
            set={
                "total_quantity_sold":
                    "source.total_quantity_sold",

                "total_revenue":
                    "source.total_revenue",

                "total_orders":
                    "source.total_orders",
            },
        )
        .whenNotMatchedInsert(
            condition="source._is_deleted = false",
            values={
                "product":
                    "source.product",

                "total_quantity_sold":
                    "source.total_quantity_sold",

                "total_revenue":
                    "source.total_revenue",

                "total_orders":
                    "source.total_orders",
            },
        )
        .execute()
    )

    logger.info(
        "Gold CDF MERGE completed | target=%s",
        target_table,
    )


# ============================================================
# 6. MAIN PIPELINE ORCHESTRATION
# ============================================================

def run_gold_incremental_cdf(
    spark: SparkSession,
    config: PipelineConfig,
) -> None:
    """
    Execute one bounded incremental Gold CDF processing run.

    Requires serialized execution and an existing consistent
    Gold baseline and checkpoint.

    Gold MERGE and checkpoint advancement are independent
    transactions. Authoritative recomputation prevents additive
    double counting during serialized retries.
    """

    if spark is None:
        raise ValueError("SparkSession must not be None.")

    if not isinstance(config, PipelineConfig):
        raise TypeError("config must be a PipelineConfig instance.")

    source_table = config.silver_streaming_orders
    target_table = config.gold_cdf_product_sales
    checkpoint_table = config.cdf_processing_checkpoint

    stage = "preflight"

    gold_merge_attempted = False
    gold_merge_completed = False

    logger.info(
        "Starting Gold incremental CDF pipeline | "
        "source=%s | target=%s | checkpoint=%s",
        source_table,
        target_table,
        checkpoint_table,
    )

    try:

        # ----------------------------------------------------
        # Preflight validation
        # ----------------------------------------------------

        for table_name in (
            source_table,
            target_table,
            checkpoint_table,
        ):
            _verify_delta_table(spark, table_name)

        _validate_source_schema(
            spark.table(source_table)
        )

        target_df = spark.table(target_table)

        _validate_exact_schema(
            target_df,
            GOLD_SCHEMA,
            target_table,
        )

        _validate_exact_schema(
            spark.table(checkpoint_table),
            CHECKPOINT_SCHEMA,
            checkpoint_table,
        )

        _verify_cdf_enabled(spark, source_table)

        _verify_unique_gold_products(target_df)

        # ----------------------------------------------------
        # Determine the version range
        # ----------------------------------------------------

        stage = "checkpoint_read"

        previous_version = get_checkpoint_version(
            spark,
            checkpoint_table,
        )

        end_version = _get_latest_delta_version(
            spark,
            source_table,
        )

        logger.info(
            "Version state | checkpoint=%s | latest=%s",
            previous_version,
            end_version,
        )

        if previous_version > end_version:
            raise RuntimeError(
                "Checkpoint exceeds the latest Silver version. "
                f"Checkpoint={previous_version}, "
                f"Silver={end_version}. "
                "Manual investigation is required."
            )

        if previous_version == end_version:
            logger.info(
                "Pipeline already up to date | version=%s. "
                "No Gold or checkpoint writes performed.",
                end_version,
            )
            return

        start_version = previous_version + 1

        # ----------------------------------------------------
        # Read bounded CDF
        # ----------------------------------------------------

        stage = "cdf_read"

        cdf_df = read_cdf_changes(
            spark,
            source_table,
            start_version,
            end_version,
        )

        # Spark may defer CDF errors until this action.

        try:
            cdf_count = cdf_df.count()

        except Exception:
            logger.exception(
                "CDF materialization failed | range=[%s, %s]. "
                "Check retained history and CDF availability. "
                "Checkpoint will not advance.",
                start_version,
                end_version,
            )
            raise

        logger.info(
            "CDF records read | start=%s | end=%s | records=%s",
            start_version,
            end_version,
            cdf_count,
        )

        # ----------------------------------------------------
        # Maintenance-only version handling
        # ----------------------------------------------------

        if cdf_count == 0:

            logger.info(
                "Valid CDF range contains no change records. "
                "Skipping Gold MERGE."
            )

            stage = "checkpoint_advancement"

            update_checkpoint_version(
                spark,
                checkpoint_table,
                previous_version,
                end_version,
            )

            logger.info(
                "Maintenance-only processing completed | version=%s",
                end_version,
            )

            return

        # ----------------------------------------------------
        # Identify affected products
        # ----------------------------------------------------

        stage = "affected_product_extraction"

        affected_products = extract_affected_products(
            cdf_df
        )

        affected_count = affected_products.count()

        if affected_count == 0:
            raise RuntimeError(
                "Non-empty CDF returned no affected products."
            )

        logger.info(
            "Affected products identified | count=%s",
            affected_count,
        )

        # ----------------------------------------------------
        # Read a consistent Silver snapshot
        # ----------------------------------------------------

        stage = "snapshot_read"

        silver_snapshot = (
            spark.read
            .format("delta")
            .option("versionAsOf", end_version)
            .table(source_table)
        )

        logger.info(
            "Pinned Silver snapshot selected | version=%s",
            end_version,
        )

        # ----------------------------------------------------
        # Recompute affected product metrics
        # ----------------------------------------------------

        stage = "product_reconciliation"

        reconciliation_df = build_product_reconciliation(
            silver_snapshot,
            affected_products,
        )

        # Recheck checkpoint before writing.
        # This is a defensive guard, not a concurrency lock.

        stage = "pre_merge_checkpoint_guard"

        current_checkpoint = get_checkpoint_version(
            spark,
            checkpoint_table,
        )

        if current_checkpoint != previous_version:
            raise RuntimeError(
                "Checkpoint changed during processing. "
                "Aborting before Gold MERGE."
            )

        # ----------------------------------------------------
        # Write Gold
        # ----------------------------------------------------

        stage = "gold_merge"

        gold_merge_attempted = True

        merge_product_sales_to_gold(
            spark,
            reconciliation_df,
            target_table,
        )

        gold_merge_completed = True

        # ----------------------------------------------------
        # Advance checkpoint after successful Gold write
        # ----------------------------------------------------

        stage = "checkpoint_advancement"

        update_checkpoint_version(
            spark,
            checkpoint_table,
            previous_version,
            end_version,
        )

        logger.info(
            "Gold incremental CDF pipeline completed | "
            "start=%s | end=%s | cdf_records=%s | "
            "affected_products=%s",
            start_version,
            end_version,
            cdf_count,
            affected_count,
        )

    except Exception:

        logger.exception(
            "Gold incremental CDF pipeline failed | stage=%s | "
            "gold_merge_attempted=%s | gold_merge_completed=%s",
            stage,
            gold_merge_attempted,
            gold_merge_completed,
        )

        if gold_merge_attempted:
            logger.error(
                "Gold may already contain recomputed values. "
                "Inspect Gold and checkpoint state before retrying. "
                "A serialized retry recomputes authoritative "
                "totals instead of adding the same deltas."
            )

        raise
