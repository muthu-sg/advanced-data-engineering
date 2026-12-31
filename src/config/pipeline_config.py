"""Centralized configuration for the E-Commerce and Customer CDC/SCD2 pipelines.

Uses only the Python standard library so this module can be imported safely in
both local Python environments and Databricks jobs without requiring PySpark,
``dbutils``, credentials, or filesystem access during import.
"""

from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Optional

# Valid unquoted Unity Catalog identifier (letters, digits, underscore; cannot start with digit)
_IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

# Supported absolute path prefixes for Databricks Volumes, DBFS, and cloud object storage
_ALLOWED_URI_SCHEMES = ("abfss://", "s3://", "s3a://", "gs://", "dbfs:/")

# Default pipeline table short names managed within the configured catalog and schema
_TABLE_NAMES: tuple[str, ...] = (
    "bronze_autoloader_orders",
    "silver_streaming_orders",
    "gold_streaming_product_sales",
    "gold_streaming_city_sales",
    "gold_streaming_payment_sales",
    "gold_cdf_product_sales",
    "cdf_processing_checkpoint",
    "customer_source_cdc",
    "dim_customers_scd2",
    "scd2_cdc_checkpoint",
    "scd2_processing_audit",
)


def _validate_identifier(value: str, field_name: str) -> str:
    """Validate and normalize a Unity Catalog identifier (catalog, schema, or table)."""
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string, got {type(value).__name__}.")

    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"{field_name} cannot be empty or whitespace.")
    if not _IDENTIFIER_PATTERN.match(cleaned):
        raise ValueError(
            f"Invalid {field_name} {cleaned!r}. Expected an unquoted identifier "
            "matching ^[A-Za-z_][A-Za-z0-9_]*$."
        )
    return cleaned


def _normalize_dir_path(value: str, field_name: str) -> str:
    """Validate a directory path and ensure it ends with a single forward slash."""
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string, got {type(value).__name__}.")

    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"{field_name} cannot be empty or whitespace.")
    if "\x00" in cleaned:
        raise ValueError(f"{field_name} must not contain null bytes.")
    if not (cleaned.startswith("/") or cleaned.startswith(_ALLOWED_URI_SCHEMES)):
        raise ValueError(
            f"Invalid {field_name} {cleaned!r}. Expected an absolute path starting "
            f"with '/' or one of {_ALLOWED_URI_SCHEMES}."
        )
    return cleaned.rstrip("/") + "/"


@dataclass(frozen=True)
class PipelineConfig:
    """Immutable configuration container for Databricks Unity Catalog pipelines.

    Default values preserve the existing ``workspace.ecommerce`` Unity Catalog
    namespace and checkpoint directories while allowing ``catalog``, ``schema``,
    and individual Volume/checkpoint paths to be overridden per environment.

    Attributes:
        catalog: Unity Catalog catalog name (default: ``"workspace"``).
        schema: Unity Catalog schema name (default: ``"ecommerce"``).
        raw_orders_path: Landing directory for incoming order CSV files.
            Defaults to ``/Volumes/<catalog>/<schema>/raw_orders/``.
        checkpoint_root: Base directory for Auto Loader and streaming checkpoints.
            Defaults to ``/Volumes/<catalog>/<schema>/checkpoints/``.
        autoloader_schema_path: Auto Loader inferred schema metadata location.
            Defaults to ``<checkpoint_root>schema/``.
        bronze_checkpoint_path: Auto Loader Bronze stream checkpoint location.
            Defaults to ``<checkpoint_root>autoloader_bronze_table/``.
        silver_checkpoint_path: Structured Streaming Silver checkpoint location.
            Defaults to ``<checkpoint_root>silver_streaming_orderkey/``.
    """

    catalog: str = "workspace"
    schema: str = "ecommerce"
    raw_orders_path: Optional[str] = None
    checkpoint_root: Optional[str] = None
    autoloader_schema_path: Optional[str] = None
    bronze_checkpoint_path: Optional[str] = None
    silver_checkpoint_path: Optional[str] = None

    def __post_init__(self) -> None:
        """Validate identifiers, resolve derived paths, and check path isolation."""
        catalog = _validate_identifier(self.catalog, "catalog")
        schema = _validate_identifier(self.schema, "schema")
        object.__setattr__(self, "catalog", catalog)
        object.__setattr__(self, "schema", schema)

        volume_base = f"/Volumes/{catalog}/{schema}"

        raw_orders = (
            f"{volume_base}/raw_orders/"
            if self.raw_orders_path is None
            else _normalize_dir_path(self.raw_orders_path, "raw_orders_path")
        )
        checkpoint_root = (
            f"{volume_base}/checkpoints/"
            if self.checkpoint_root is None
            else _normalize_dir_path(self.checkpoint_root, "checkpoint_root")
        )

        # Child paths derive from the resolved checkpoint_root unless explicitly overridden
        autoloader_schema = (
            f"{checkpoint_root}schema/"
            if self.autoloader_schema_path is None
            else _normalize_dir_path(self.autoloader_schema_path, "autoloader_schema_path")
        )
        bronze_checkpoint = (
            f"{checkpoint_root}autoloader_bronze_table/"
            if self.bronze_checkpoint_path is None
            else _normalize_dir_path(self.bronze_checkpoint_path, "bronze_checkpoint_path")
        )
        silver_checkpoint = (
            f"{checkpoint_root}silver_streaming_orderkey/"
            if self.silver_checkpoint_path is None
            else _normalize_dir_path(self.silver_checkpoint_path, "silver_checkpoint_path")
        )

        # Guard against accidentally reusing the same directory across distinct roles
        distinct_paths = {
            "raw_orders_path": raw_orders,
            "checkpoint_root": checkpoint_root,
            "autoloader_schema_path": autoloader_schema,
            "bronze_checkpoint_path": bronze_checkpoint,
            "silver_checkpoint_path": silver_checkpoint,
        }
        seen: dict[str, str] = {}
        for name, path in distinct_paths.items():
            if path in seen:
                raise ValueError(
                    f"{name} must not match {seen[path]} ({path!r})."
                )
            seen[path] = name

        object.__setattr__(self, "raw_orders_path", raw_orders)
        object.__setattr__(self, "checkpoint_root", checkpoint_root)
        object.__setattr__(self, "autoloader_schema_path", autoloader_schema)
        object.__setattr__(self, "bronze_checkpoint_path", bronze_checkpoint)
        object.__setattr__(self, "silver_checkpoint_path", silver_checkpoint)

    @property
    def full_schema_name(self) -> str:
        """Return the qualified ``<catalog>.<schema>`` namespace."""
        return f"{self.catalog}.{self.schema}"

    def table_name(self, name: str) -> str:
        """Return a validated fully qualified Unity Catalog table name."""
        short_name = _validate_identifier(name, "table name")
        return f"{self.catalog}.{self.schema}.{short_name}"

    @property
    def bronze_autoloader_orders(self) -> str:
        """Fully qualified Auto Loader Bronze orders table name."""
        return self.table_name("bronze_autoloader_orders")

    @property
    def silver_streaming_orders(self) -> str:
        """Fully qualified Structured Streaming Silver orders table name."""
        return self.table_name("silver_streaming_orders")

    @property
    def gold_streaming_product_sales(self) -> str:
        """Fully qualified Gold streaming product sales table name."""
        return self.table_name("gold_streaming_product_sales")

    @property
    def gold_streaming_city_sales(self) -> str:
        """Fully qualified Gold streaming city sales table name."""
        return self.table_name("gold_streaming_city_sales")

    @property
    def gold_streaming_payment_sales(self) -> str:
        """Fully qualified Gold streaming payment sales table name."""
        return self.table_name("gold_streaming_payment_sales")

    @property
    def gold_cdf_product_sales(self) -> str:
        """Fully qualified Gold CDF incremental product sales table name."""
        return self.table_name("gold_cdf_product_sales")

    @property
    def cdf_processing_checkpoint(self) -> str:
        """Fully qualified CDF Gold processing checkpoint table name."""
        return self.table_name("cdf_processing_checkpoint")

    @property
    def customer_source_cdc(self) -> str:
        """Fully qualified CDF-enabled customer CDC source table name."""
        return self.table_name("customer_source_cdc")

    @property
    def dim_customers_scd2(self) -> str:
        """Fully qualified SCD Type 2 customer dimension table name."""
        return self.table_name("dim_customers_scd2")

    @property
    def scd2_cdc_checkpoint(self) -> str:
        """Fully qualified SCD Type 2 CDC checkpoint table name."""
        return self.table_name("scd2_cdc_checkpoint")

    @property
    def scd2_processing_audit(self) -> str:
        """Fully qualified SCD Type 2 batch processing audit table name."""
        return self.table_name("scd2_processing_audit")

    def all_tables(self) -> dict[str, str]:
        """Return a mapping of short table names to fully qualified table names."""
        return {name: self.table_name(name) for name in _TABLE_NAMES}
