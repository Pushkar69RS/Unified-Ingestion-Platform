"""Pydantic v2 schemas for the Control Plane and Data Plane."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field

CanonicalType = Literal["string", "int64", "float64", "decimal", "bool", "timestamp"]
EnvironmentType = Literal["local", "aws", "azure"]
WriteMode = Literal["append", "overwrite", "upsert"]
FilterOperator = Literal["==", "!=", ">", ">=", "<", "<=", "in", "not_in", "contains"]
RunStatus = Literal["pending", "running", "completed", "failed", "cancelled"]


class ColumnMetadata(BaseModel):
    """Discovered column schema metadata from a source entity."""

    name: str
    native_type: str
    canonical_type: CanonicalType
    nullable: bool = True
    sample_values: list[Any] = Field(default_factory=list)


class ColumnMapping(BaseModel):
    """User-configured projection, rename, type cast, and default rule."""

    source_column: str
    target_column: str
    target_type: CanonicalType
    selected: bool = True
    default_value: Any | None = None


class FilterRule(BaseModel):
    """Row-level filter rule compiled to SQL pushdown or PyArrow compute."""

    column: str
    operator: FilterOperator
    value: Any


class VolumeControls(BaseModel):
    """Throughput, sampling, incremental watermark, and partitioning settings."""

    batch_size: int = Field(default=500, ge=1, le=500000)
    max_rows_limit: int | None = Field(default=None, ge=1)
    rate_limit_rows_per_sec: float | None = Field(default=None, gt=0)
    incremental_column: str | None = None
    partition_by: list[str] = Field(default_factory=list)


class ConnectionCreate(BaseModel):
    """Request payload for creating a connection profile."""

    name: str = Field(min_length=1, max_length=120)
    connector_type: str = Field(min_length=1, max_length=60)
    environment: EnvironmentType = "local"
    config: dict[str, Any] = Field(default_factory=dict)
    secrets: dict[str, str] = Field(default_factory=dict)


class ConnectionUpdate(BaseModel):
    """Request payload for updating an existing connection profile."""

    name: str | None = Field(default=None, min_length=1, max_length=120)
    connector_type: str | None = Field(default=None, min_length=1, max_length=60)
    environment: EnvironmentType | None = None
    config: dict[str, Any] | None = None
    secrets: dict[str, str] | None = None


class ConnectionResponse(BaseModel):
    """Serialized connection profile returned by the Control Plane API."""

    id: str
    name: str
    connector_type: str
    environment: EnvironmentType
    config: dict[str, Any]
    has_secrets: bool
    secret_keys: list[str] = Field(default_factory=list)
    created_at: datetime
    updated_at: datetime


class ConnectionTestResult(BaseModel):
    """Result of testing connectivity for a connection profile."""

    success: bool
    message: str
    latency_ms: float | None = None


class PipelineSpec(BaseModel):
    """Full declarative specification of an ingestion pipeline."""

    name: str = Field(min_length=1, max_length=160)
    description: str = ""
    environment: EnvironmentType = "local"
    source_connection_id: str
    source_entity: str = Field(min_length=1)
    target_connection_id: str
    target_entity: str = Field(min_length=1)
    write_mode: WriteMode = "append"
    primary_keys: list[str] = Field(default_factory=list)
    column_mappings: list[ColumnMapping] = Field(default_factory=list)
    filters: list[FilterRule] = Field(default_factory=list)
    volume_controls: VolumeControls = Field(default_factory=VolumeControls)


class PipelineUpdate(BaseModel):
    """Partial or full update payload for an existing pipeline."""

    name: str | None = Field(default=None, min_length=1, max_length=160)
    description: str | None = None
    environment: EnvironmentType | None = None
    source_connection_id: str | None = None
    source_entity: str | None = None
    target_connection_id: str | None = None
    target_entity: str | None = None
    write_mode: WriteMode | None = None
    primary_keys: list[str] | None = None
    column_mappings: list[ColumnMapping] | None = None
    filters: list[FilterRule] | None = None
    volume_controls: VolumeControls | None = None


class PipelineResponse(PipelineSpec):
    """Saved pipeline configuration returned by the Control Plane API."""

    id: str
    created_at: datetime
    updated_at: datetime


class PreviewRequest(BaseModel):
    """Dry-run preview request using either a saved pipeline_id or an inline spec."""

    pipeline_id: str | None = None
    spec: PipelineSpec | None = None
    limit: int = Field(default=100, ge=1, le=500)


class PreviewColumn(BaseModel):
    """Column description in a live preview response."""

    name: str
    arrow_type: str


class PreviewResponse(BaseModel):
    """Live dry-run preview response with transformed rows and pushdown info."""

    columns: list[PreviewColumn]
    rows: list[dict[str, Any]]
    total_sampled: int
    pushdown_used: bool
    pushdown_sql: str | None = None


class PipelineRunResponse(BaseModel):
    """Telemetry and execution logs for a pipeline run."""

    id: str
    pipeline_id: str
    pipeline_name: str
    environment: EnvironmentType
    status: RunStatus
    rows_read: int
    rows_filtered_in: int
    rows_written: int
    batches_processed: int
    throughput_rows_per_sec: float
    last_watermark: str | None = None
    progress_pct: float
    started_at: datetime | None = None
    completed_at: datetime | None = None
    duration_seconds: float = 0.0
    error_message: str | None = None
    logs: list[str] = Field(default_factory=list)
