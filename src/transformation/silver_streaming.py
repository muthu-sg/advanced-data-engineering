"""Automation-ready Silver Structured Streaming transformation module.

Reads incremental Bronze order records from Delta using Structured Streaming
with ``trigger(availableNow=True)``, applies the existing cleaning and SHA-256
``order_key`` logic from ``10_streaming_silver.ipynb``, deterministically
deduplicates each micro-batch by ``order_key``, and merges into the existing
CDF-enabled Silver Delta table.

Importing this module does not create a ``SparkSession``, load PySpark or Delta
libraries, execute streaming queries, modify Delta tables, or touch checkpoint
directories.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from src.config import PipelineConfig

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

logger = logging.getLogger(__name__)

# Temporary helper column names used only during intra-batch deduplication
_ROW_TIEBREAK_COL = "__silver_row_tiebreak"
_ROW_NUM_COL = "__silver_row_num"


def clean_orders(df: DataFrame) -> DataFrame:
    """Apply the Silver cleaning and validation logic from notebook 10 cell 17.

    Preserves all other incoming columns and Bronze metadata without altering
    Spark ANSI mode, session settings, or adding extra business rules.

    Args:
        df: Raw Bronze orders DataFrame.

    Returns:
        Cleaned and filtered orders DataFrame with derived ``total_amount``.
    """
    from pyspark.sql.functions import col, trim

    return (
        df
        .withColumn("customer_name", trim(col("customer_name")))
        .withColumn("city", trim(col("city")))
        .withColumn("product", trim(col("product")))
        .withColumn("quantity", col("quantity").cast("integer"))
        .withColumn("price", col("price").cast("double"))
        .withColumn("total_amount", col("quantity") * col("price"))
        .filter(
            (col("quantity") > 0)
            & (col("price") > 0)
            & col("order_id").isNotNull()
        )
    )


def add_order_key(df: DataFrame) -> DataFrame:
    """Add the composite SHA-256 ``order_key`` column from notebook 10 cell 18.

    Hash input ordering, delimiter, null coalescing, casting, and bit length
    are kept identical to the existing Silver table and SQL backfill logic:
    ``sha2(concat_ws("|", coalesce(_source_file, ""), order_id::string), 256)``.

    Args:
        df: Orders DataFrame containing ``_source_file`` and ``order_id``.

    Returns:
        DataFrame with the ``order_key`` column added or replaced.
    """
    from pyspark.sql.functions import coalesce, col, concat_ws, lit, sha2

    return df.withColumn(
        "order_key",
        sha2(
            concat_ws(
                "|",
                coalesce(col("_source_file"), lit("")),
                col("order_id").cast("string"),
            ),
            256,
        ),
    )


def deduplicate_orders(df: DataFrame) -> DataFrame:
    """Deterministically keep one record per ``order_key`` within a micro-batch.

    Orders rows within each ``order_key`` partition by the latest
    ``_ingestion_timestamp`` (descending, nulls last). Timestamp ties are
    resolved deterministically using a SHA-256 hash of the complete row
    contents serialized as JSON with sorted column names and null fields
    retained. Temporary helper columns are dropped before returning.

    Args:
        df: Cleaned orders DataFrame containing ``order_key`` and
            ``_ingestion_timestamp``.

    Returns:
        Deduplicated DataFrame with exactly one row per ``order_key``.

    Raises:
        ValueError: If ``order_key`` or ``_ingestion_timestamp`` is missing.
    """
    required_cols = {"order_key", "_ingestion_timestamp"}
    missing_cols = sorted(required_cols.difference(df.columns))
    if missing_cols:
        raise ValueError(
            f"Input DataFrame is missing required column(s) for deduplication: {missing_cols}."
        )

    from pyspark.sql.functions import col, row_number, sha2, struct, to_json
    from pyspark.sql.window import Window

    # Sort column names so the tie-break fingerprint is independent of column order
    content_columns = [col(name) for name in sorted(df.columns)]
    tiebreak_expr = sha2(
        to_json(struct(*content_columns), options={"ignoreNullFields": "false"}),
        256,
    )

    window_spec = Window.partitionBy("order_key").orderBy(
        col("_ingestion_timestamp").desc_nulls_last(),
        col(_ROW_TIEBREAK_COL).desc(),
    )

    before_count = df.count()

    deduped_df = (
        df
        .withColumn(_ROW_TIEBREAK_COL, tiebreak_expr)
        .withColumn(_ROW_NUM_COL, row_number().over(window_spec))
        .filter(col(_ROW_NUM_COL) == 1)
        .drop(_ROW_NUM_COL, _ROW_TIEBREAK_COL)
    )

    after_count = deduped_df.count()
    duplicates_removed = before_count - after_count
    if duplicates_removed > 0:
        logger.warning(
            "Removed %d duplicate record(s) by order_key within micro-batch "
            "(before=%d, after=%d).",
            duplicates_removed,
            before_count,
            after_count,
        )
    else:
        logger.info(
            "No duplicate order_key records found within micro-batch (records=%d).",
            after_count,
        )

    return deduped_df


def merge_to_silver(
    batch_df: DataFrame,
    batch_id: int,
    config: PipelineConfig,
) -> None:
    """Clean, key, deduplicate, and MERGE one streaming micro-batch into Silver.

    Uses ``batch_df.sparkSession`` rather than a module-level or captured Spark
    session so the callback remains serialization-safe. Does not create,
    overwrite, drop, truncate, or alter the target table.

    Args:
        batch_df: Streaming micro-batch DataFrame from Bronze.
        batch_id: Monotonic Spark Structured Streaming micro-batch identifier.
        config: Validated ``PipelineConfig`` (pure standard-library strings).

    Raises:
        TypeError: If ``config`` is not a ``PipelineConfig`` instance.
        RuntimeError: If the target Silver Delta table does not exist.
        Exception: Re-raises any processing or MERGE exception after logging.
    """
    if not isinstance(config, PipelineConfig):
        raise TypeError(
            f"config must be a PipelineConfig instance, got {type(config).__name__}."
        )

    from delta.tables import DeltaTable

    batch_spark = batch_df.sparkSession
    target_table = config.silver_streaming_orders

    try:
        if not batch_spark.catalog.tableExists(target_table):
            raise RuntimeError(
                f"Target Silver table {target_table!r} does not exist. "
                "Create and configure the CDF-enabled table before running this job."
            )

        incoming_count = batch_df.count()
        if incoming_count == 0:
            logger.info(
                "Batch %s: skipped (incoming_records=0, target=%s).",
                batch_id,
                target_table,
            )
            return

        keyed_df = add_order_key(clean_orders(batch_df))
        valid_count = keyed_df.count()
        if valid_count == 0:
            logger.info(
                "Batch %s: skipped (incoming_records=%d, valid_records=0, target=%s).",
                batch_id,
                incoming_count,
                target_table,
            )
            return

        deduped_df = deduplicate_orders(keyed_df)
        merged_count = deduped_df.count()
        duplicate_count = valid_count - merged_count

        silver_delta = DeltaTable.forName(batch_spark, target_table)

        (
            silver_delta.alias("target")
            .merge(
                deduped_df.alias("source"),
                "target.order_key = source.order_key",
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

        logger.info(
            "Batch %s MERGE completed | target=%s | incoming_records=%d | "
            "valid_records=%d | duplicate_records_removed=%d | merged_records=%d",
            batch_id,
            target_table,
            incoming_count,
            valid_count,
            duplicate_count,
            merged_count,
        )
    except Exception:
        logger.exception(
            "Batch %s failed during Silver MERGE | target=%s",
            batch_id,
            target_table,
        )
        raise


def run_silver_streaming(spark: SparkSession, config: PipelineConfig) -> None:
    """Execute one incremental Structured Streaming run from Bronze to Silver.

    Reads from ``config.bronze_autoloader_orders`` and executes exactly one
    ``foreachBatch`` streaming query with ``trigger(availableNow=True)`` using
    the existing ``config.silver_checkpoint_path``. Fails fast if the existing
    Silver target table is missing.

    Args:
        spark: Active Databricks or PySpark ``SparkSession``.
        config: Validated ``PipelineConfig`` supplying source, target, and
            checkpoint configuration.

    Raises:
        ValueError: If ``spark`` is ``None``.
        TypeError: If ``config`` is not a ``PipelineConfig`` instance.
        RuntimeError: If the target Silver Delta table does not exist.
        Exception: Re-raises any streaming or MERGE exception after logging so
            Lakeflow Jobs records the failure and can trigger retries.
    """
    if spark is None:
        raise ValueError("An active SparkSession must be provided as 'spark'.")
    if not isinstance(config, PipelineConfig):
        raise TypeError(
            f"config must be a PipelineConfig instance, got {type(config).__name__}."
        )

    source_table = config.bronze_autoloader_orders
    target_table = config.silver_streaming_orders
    checkpoint_path = config.silver_checkpoint_path

    if not spark.catalog.tableExists(target_table):
        raise RuntimeError(
            f"Target Silver table {target_table!r} does not exist. "
            "This module will not auto-create, overwrite, or alter existing tables."
        )

    logger.info(
        "Starting Silver streaming pipeline | source=%s | target=%s | checkpoint_location=%s",
        source_table,
        target_table,
        checkpoint_path,
    )

    # Capture only the immutable, pure-stdlib PipelineConfig in the closure
    def _foreach_batch_handler(batch_df: DataFrame, batch_id: int) -> None:
        merge_to_silver(batch_df, batch_id, config)

    try:
        orders_stream = spark.readStream.table(source_table)

        silver_query = (
            orders_stream.writeStream
            .foreachBatch(_foreach_batch_handler)
            .option("checkpointLocation", checkpoint_path)
            .trigger(availableNow=True)
            .start()
        )

        silver_query.awaitTermination()

        logger.info(
            "Silver streaming pipeline completed | source=%s | target=%s | "
            "query_id=%s | run_id=%s",
            source_table,
            target_table,
            getattr(silver_query, "id", None),
            getattr(silver_query, "runId", None),
        )
    except Exception:
        logger.exception(
            "Silver streaming pipeline failed | source=%s | target=%s | checkpoint_location=%s",
            source_table,
            target_table,
            checkpoint_path,
        )
        raise
