"""Base connector interfaces, type mapping helpers, and ConnectorRegistry."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, Iterator, Literal

import pyarrow as pa

from app.cloud.providers import CloudProviderAdapter
from app.schemas import CanonicalType, ColumnMetadata, FilterRule


def arrow_type_to_canonical(arrow_type: pa.DataType) -> CanonicalType:
    """Map a PyArrow DataType to our normalized CanonicalType."""
    if pa.types.is_boolean(arrow_type):
        return "bool"
    if pa.types.is_integer(arrow_type):
        return "int64"
    if pa.types.is_floating(arrow_type):
        return "float64"
    if pa.types.is_decimal(arrow_type):
        return "decimal"
    if pa.types.is_timestamp(arrow_type) or pa.types.is_date(arrow_type):
        return "timestamp"
    return "string"


def sql_type_to_canonical(sql_type_str: str) -> CanonicalType:
    """Map a SQL native type string to our normalized CanonicalType."""
    upper = sql_type_str.upper()
    if "BOOL" in upper:
        return "bool"
    if any(tok in upper for tok in ("INT", "SERIAL", "BIGINT", "SMALLINT")):
        return "int64"
    if any(tok in upper for tok in ("NUMERIC", "DECIMAL")):
        return "decimal"
    if any(tok in upper for tok in ("FLOAT", "DOUBLE", "REAL")):
        return "float64"
    if any(tok in upper for tok in ("TIMESTAMP", "DATETIME", "DATE")):
        return "timestamp"
    return "string"


def canonical_to_arrow(canonical_type: CanonicalType) -> pa.DataType:
    """Convert a CanonicalType string into a concrete PyArrow DataType."""
    mapping: dict[CanonicalType, pa.DataType] = {
        "string": pa.string(),
        "int64": pa.int64(),
        "float64": pa.float64(),
        "decimal": pa.decimal128(18, 4),
        "bool": pa.bool_(),
        "timestamp": pa.timestamp("us", tz="UTC"),
    }
    return mapping[canonical_type]


class BaseSource(ABC):
    """Abstract streaming source connector."""

    supports_predicate_pushdown: bool = False

    def __init__(
        self,
        config: dict[str, Any],
        secrets: dict[str, str],
        cloud_adapter: CloudProviderAdapter,
    ) -> None:
        self.config = config
        self.secrets = secrets
        self.cloud_adapter = cloud_adapter
        self.last_error: str | None = None
        self.last_pushdown_sql: str | None = None

    @abstractmethod
    def test_connection(self) -> bool:
        """Return True if the source is reachable and valid."""

    @abstractmethod
    def discover_entities(self) -> list[str]:
        """List discoverable tables, files, or API endpoints."""

    @abstractmethod
    def discover_schema(self, entity: str) -> list[ColumnMetadata]:
        """Inspect column metadata and sample values for an entity."""

    @abstractmethod
    def stream_batches(
        self,
        entity: str,
        columns: list[str] | None = None,
        filters: list[FilterRule] | None = None,
        batch_size: int = 1000,
        watermark_col: str | None = None,
        watermark_val: Any | None = None,
    ) -> Iterator[pa.Table]:
        """Stream bounded PyArrow Tables without loading the full dataset."""

    def estimate_row_count(
        self,
        entity: str,
        filters: list[FilterRule] | None = None,
        watermark_col: str | None = None,
        watermark_val: Any | None = None,
    ) -> int | None:
        """Optionally return estimated row count for progress calculation."""
        return None


class BaseTarget(ABC):
    """Abstract streaming target connector."""

    def __init__(
        self,
        config: dict[str, Any],
        secrets: dict[str, str],
        cloud_adapter: CloudProviderAdapter,
    ) -> None:
        self.config = config
        self.secrets = secrets
        self.cloud_adapter = cloud_adapter
        self.last_error: str | None = None

    @abstractmethod
    def test_connection(self) -> bool:
        """Return True if the target destination is reachable and writable."""

    @abstractmethod
    def write_chunk(
        self,
        entity: str,
        table: pa.Table,
        mode: Literal["append", "overwrite", "upsert"],
        primary_keys: list[str],
        partition_by: list[str],
    ) -> int:
        """Write a bounded PyArrow Table chunk and return number of rows written."""

    @abstractmethod
    def finalize(self) -> None:
        """Flush buffers, release handles, or commit staged writes."""


class ConnectorRegistry:
    """Central registry for pluggable source and target connectors."""

    _sources: dict[str, type[BaseSource]] = {}
    _targets: dict[str, type[BaseTarget]] = {}

    @classmethod
    def register_source(cls, connector_type: str):
        """Decorator to register a BaseSource subclass under connector_type."""

        def decorator(subclass: type[BaseSource]) -> type[BaseSource]:
            cls._sources[connector_type.lower()] = subclass
            return subclass

        return decorator

    @classmethod
    def register_target(cls, connector_type: str):
        """Decorator to register a BaseTarget subclass under connector_type."""

        def decorator(subclass: type[BaseTarget]) -> type[BaseTarget]:
            cls._targets[connector_type.lower()] = subclass
            return subclass

        return decorator

    @classmethod
    def get_source(
        cls,
        connector_type: str,
        config: dict[str, Any],
        secrets: dict[str, str],
        cloud_adapter: CloudProviderAdapter,
    ) -> BaseSource:
        source_cls = cls._sources.get(connector_type.lower())
        if not source_cls:
            raise ValueError(
                f"Unknown source connector type {connector_type!r}. "
                f"Registered sources: {sorted(cls._sources.keys())}"
            )
        return source_cls(config=config, secrets=secrets, cloud_adapter=cloud_adapter)

    @classmethod
    def get_target(
        cls,
        connector_type: str,
        config: dict[str, Any],
        secrets: dict[str, str],
        cloud_adapter: CloudProviderAdapter,
    ) -> BaseTarget:
        target_cls = cls._targets.get(connector_type.lower())
        if not target_cls:
            raise ValueError(
                f"Unknown target connector type {connector_type!r}. "
                f"Registered targets: {sorted(cls._targets.keys())}"
            )
        return target_cls(config=config, secrets=secrets, cloud_adapter=cloud_adapter)

    @classmethod
    def list_source_types(cls) -> list[str]:
        return sorted(cls._sources.keys())

    @classmethod
    def list_target_types(cls) -> list[str]:
        return sorted(cls._targets.keys())
