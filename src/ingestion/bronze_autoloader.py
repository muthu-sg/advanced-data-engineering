"""Automation-ready Bronze Auto Loader ingestion module.

Streams incoming CSV order files from a Unity Catalog Volume into the Bronze
Delta table using Databricks Auto Loader (``cloudFiles``) with
``trigger(availableNow=True)``.

Importing this module does not create a ``SparkSession``, execute streaming
queries, modify Delta tables, or touch checkpoint directories.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from src.config import PipelineConfig

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)


def run_bronze_ingestion(spark: SparkSession, config: PipelineConfig) -> None:
    """Execute one incremental Auto Loader ingestion run into the Bronze table.

    Mirrors the production-tested source and sink options from
    ``05_autoloader_ingestion.ipynb`` while sourcing all paths and table names
    from ``PipelineConfig`` and executing exactly one streaming query per call.

    Args:
        spark: Active Databricks or PySpark ``SparkSession``.
        config: Validated ``PipelineConfig`` supplying Volume, schema,
            checkpoint, and target table configuration.

    Raises:
        ValueError: If ``spark`` is ``None``.
        TypeError: If ``config`` is not a ``PipelineConfig`` instance.
        Exception: Re-raises any ingestion or streaming exception after logging
            so Lakeflow Jobs records the failure and can trigger retries.
    """
    if spark is None:
        raise ValueError("An active SparkSession must be provided as 'spark'.")
    if not isinstance(config, PipelineConfig):
        raise TypeError(
            f"config must be a PipelineConfig instance, got {type(config).__name__}."
        )

    # Import PySpark functions lazily so module import works without a Spark runtime
    from pyspark.sql.functions import col, current_timestamp

    logger.info(
        "Starting Bronze Auto Loader ingestion | source=%s | target=%s | "
        "schema_location=%s | checkpoint_location=%s",
        config.raw_orders_path,
        config.bronze_autoloader_orders,
        config.autoloader_schema_path,
        config.bronze_checkpoint_path,
    )

    try:
        orders_stream = (
            spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("cloudFiles.schemaLocation", config.autoloader_schema_path)
            .option("header", "true")
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
            .load(config.raw_orders_path)
            .withColumn("_ingestion_timestamp", current_timestamp())
            .withColumn("_source_file", col("_metadata.file_path"))
        )

        query = (
            orders_stream.writeStream
            .format("delta")
            .outputMode("append")
            .option("checkpointLocation", config.bronze_checkpoint_path)
            .trigger(availableNow=True)
            .toTable(config.bronze_autoloader_orders)
        )

        query.awaitTermination()

        logger.info(
            "Bronze Auto Loader ingestion completed | target=%s | query_id=%s | run_id=%s",
            config.bronze_autoloader_orders,
            getattr(query, "id", None),
            getattr(query, "runId", None),
        )
    except Exception:
        logger.exception(
            "Bronze Auto Loader ingestion failed | source=%s | target=%s | checkpoint_location=%s",
            config.raw_orders_path,
            config.bronze_autoloader_orders,
            config.bronze_checkpoint_path,
        )
        raise
