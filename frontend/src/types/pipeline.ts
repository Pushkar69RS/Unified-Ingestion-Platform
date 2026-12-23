export type CanonicalType =
  | "string"
  | "int64"
  | "float64"
  | "decimal"
  | "bool"
  | "timestamp";

export type EnvironmentType = "local" | "aws" | "azure";
export type WriteMode = "append" | "overwrite" | "upsert";
export type FilterOperator =
  | "=="
  | "!="
  | ">"
  | ">="
  | "<"
  | "<="
  | "in"
  | "not_in"
  | "contains";

export type RunStatus =
  | "pending"
  | "running"
  | "completed"
  | "failed"
  | "cancelled";

export interface ColumnMetadata {
  name: string;
  native_type: string;
  canonical_type: CanonicalType;
  nullable: boolean;
  sample_values: unknown[];
}

export interface ColumnMapping {
  source_column: string;
  target_column: string;
  target_type: CanonicalType;
  selected: boolean;
  default_value?: string | number | boolean | null;
}

export interface FilterRule {
  column: string;
  operator: FilterOperator;
  value: string | number | boolean | string[];
}

export interface VolumeControls {
  batch_size: number;
  max_rows_limit: number | null;
  rate_limit_rows_per_sec: number | null;
  incremental_column: string | null;
  partition_by: string[];
}

export interface Connection {
  id: string;
  name: string;
  connector_type: string;
  environment: EnvironmentType;
  config: Record<string, unknown>;
  has_secrets: boolean;
  secret_keys: string[];
  created_at: string;
  updated_at: string;
}

export interface ConnectionCreate {
  name: string;
  connector_type: string;
  environment: EnvironmentType;
  config: Record<string, unknown>;
  secrets: Record<string, string>;
}

export interface ConnectionTestResult {
  success: boolean;
  message: string;
  latency_ms: number | null;
}

export interface ConnectorTypes {
  sources: string[];
  targets: string[];
}

export interface PipelineSpec {
  name: string;
  description: string;
  environment: EnvironmentType;
  source_connection_id: string;
  source_entity: string;
  target_connection_id: string;
  target_entity: string;
  write_mode: WriteMode;
  primary_keys: string[];
  column_mappings: ColumnMapping[];
  filters: FilterRule[];
  volume_controls: VolumeControls;
}

export interface Pipeline extends PipelineSpec {
  id: string;
  created_at: string;
  updated_at: string;
}

export interface PreviewColumn {
  name: string;
  arrow_type: string;
}

export interface PreviewResponse {
  columns: PreviewColumn[];
  rows: Record<string, unknown>[];
  total_sampled: number;
  pushdown_used: boolean;
  pushdown_sql: string | null;
}

export interface PipelineRun {
  id: string;
  pipeline_id: string;
  pipeline_name: string;
  environment: EnvironmentType;
  status: RunStatus;
  rows_read: number;
  rows_filtered_in: number;
  rows_written: number;
  batches_processed: number;
  throughput_rows_per_sec: number;
  last_watermark: string | null;
  progress_pct: number;
  started_at: string | null;
  completed_at: string | null;
  duration_seconds: number;
  error_message: string | null;
  logs: string[];
}

export interface WatermarkState {
  pipeline_id: string;
  incremental_column: string | null;
  last_value: string | null;
  updated_at?: string;
}
