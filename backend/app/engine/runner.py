"""Volume-aware chunked pipeline runner, rate limiter, watermark manager, and live preview."""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
from sqlalchemy.orm import Session

from app.cloud.providers import get_cloud_adapter
from app.connectors import ConnectorRegistry
from app.database import (
    ConnectionModel,
    PipelineModel,
    PipelineRunModel,
    SessionLocal,
    WatermarkModel,
)
from app.engine.transformer import apply_filters, transform_table
from app.schemas import (
    ColumnMapping,
    FilterRule,
    PipelineSpec,
    PreviewColumn,
    PreviewResponse,
    VolumeControls,
)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _json_safe(val: Any) -> Any:
    if isinstance(val, datetime):
        return val.isoformat()
    if isinstance(val, Decimal):
        return float(val)
    return val


def _pipeline_model_to_spec(model: PipelineModel) -> PipelineSpec:
    return PipelineSpec(
        name=model.name,
        description=model.description,
        environment=model.environment,  # type: ignore[arg-type]
        source_connection_id=model.source_connection_id,
        source_entity=model.source_entity,
        target_connection_id=model.target_connection_id,
        target_entity=model.target_entity,
        write_mode=model.write_mode,  # type: ignore[arg-type]
        primary_keys=json.loads(model.primary_keys_json or "[]"),
        column_mappings=[
            ColumnMapping(**m) for m in json.loads(model.column_mappings_json or "[]")
        ],
        filters=[FilterRule(**f) for f in json.loads(model.filters_json or "[]")],
        volume_controls=VolumeControls(**json.loads(model.volume_controls_json or "{}")),
    )


def _instantiate_connector(conn_model: ConnectionModel, is_source: bool):
    adapter = get_cloud_adapter(conn_model.environment)
    config = json.loads(conn_model.config_json or "{}")
    secrets = adapter.decrypt_secrets_blob(conn_model.encrypted_secrets or "")
    if is_source:
        return ConnectorRegistry.get_source(conn_model.connector_type, config, secrets, adapter)
    return ConnectorRegistry.get_target(conn_model.connector_type, config, secrets, adapter)


def _compute_needed_source_columns(
    spec: PipelineSpec, supports_pushdown: bool
) -> list[str] | None:
    if not spec.column_mappings:
        return None
    cols = [m.source_column for m in spec.column_mappings if m.selected]
    if not supports_pushdown:
        for rule in spec.filters:
            if rule.column not in cols:
                cols.append(rule.column)
    if spec.volume_controls.incremental_column:
        wm_col = spec.volume_controls.incremental_column
        if wm_col not in cols:
            cols.append(wm_col)
    return cols or None


def _extract_max_watermark(table: pa.Table, col_name: str | None) -> str | None:
    if not col_name or col_name not in table.column_names or table.num_rows == 0:
        return None
    col = table[col_name]
    try:
        max_val = pc.max(col).as_py()
        if max_val is None:
            return None
        return _json_safe(max_val) if not isinstance(max_val, str) else max_val
    except Exception:
        vals = [v for v in col.to_pylist() if v is not None]
        if not vals:
            return None
        return str(max(str(v) for v in vals))


def preview_pipeline(db: Session, spec: PipelineSpec, limit: int = 100) -> PreviewResponse:
    """Run a dry-run preview (bounded to `limit` rows) without writing to the target."""
    src_conn = db.get(ConnectionModel, spec.source_connection_id)
    if not src_conn:
        raise ValueError(f"Source connection {spec.source_connection_id} not found.")

    source = _instantiate_connector(src_conn, is_source=True)
    needed_cols = _compute_needed_source_columns(spec, source.supports_predicate_pushdown)
    fetch_batch = max(limit, min(spec.volume_controls.batch_size, 1000))

    collected_tables: list[pa.Table] = []
    collected_rows = 0

    for raw_chunk in source.stream_batches(
        entity=spec.source_entity,
        columns=needed_cols,
        filters=spec.filters if source.supports_predicate_pushdown else None,
        batch_size=fetch_batch,
    ):
        filtered = (
            raw_chunk
            if source.supports_predicate_pushdown
            else apply_filters(raw_chunk, spec.filters)
        )
        if filtered.num_rows == 0:
            continue
        transformed = transform_table(filtered, spec.column_mappings)
        remaining = limit - collected_rows
        if transformed.num_rows > remaining:
            transformed = transformed.slice(0, remaining)
        collected_tables.append(transformed)
        collected_rows += transformed.num_rows
        if collected_rows >= limit:
            break

    if not collected_tables:
        # Return empty schema from column_mappings if available
        cols = [
            PreviewColumn(name=m.target_column, arrow_type=m.target_type)
            for m in spec.column_mappings
            if m.selected
        ]
        return PreviewResponse(
            columns=cols,
            rows=[],
            total_sampled=0,
            pushdown_used=source.supports_predicate_pushdown,
            pushdown_sql=source.last_pushdown_sql,
        )

    combined = pa.concat_tables(collected_tables, promote_options="permissive")
    preview_cols = [
        PreviewColumn(name=field.name, arrow_type=str(field.type))
        for field in combined.schema
    ]
    rows = [
        {k: _json_safe(v) for k, v in row.items()}
        for row in combined.to_pylist()
    ]
    return PreviewResponse(
        columns=preview_cols,
        rows=rows,
        total_sampled=combined.num_rows,
        pushdown_used=source.supports_predicate_pushdown,
        pushdown_sql=source.last_pushdown_sql,
    )


def execute_pipeline_run(run_id: str, pipeline_id: str) -> None:
    """Execute a pipeline end-to-end in bounded PyArrow chunks and update Control Plane telemetry."""
    db = SessionLocal()
    logs: list[str] = []

    def append_log(run: PipelineRunModel, msg: str) -> None:
        ts = _utcnow().strftime("%H:%M:%S")
        logs.append(f"[{ts}] {msg}")
        run.logs_json = json.dumps(logs)
        db.commit()

    run = db.get(PipelineRunModel, run_id)
    if not run:
        db.close()
        return

    target = None
    try:
        pipeline_model = db.get(PipelineModel, pipeline_id)
        if not pipeline_model:
            raise ValueError(f"Pipeline {pipeline_id} not found.")

        spec = _pipeline_model_to_spec(pipeline_model)
        src_conn = db.get(ConnectionModel, spec.source_connection_id)
        tgt_conn = db.get(ConnectionModel, spec.target_connection_id)
        if not src_conn or not tgt_conn:
            raise ValueError("Source or target connection missing.")

        run.status = "running"
        run.started_at = _utcnow()
        append_log(
            run,
            f"Starting pipeline '{spec.name}' (env={spec.environment}, mode={spec.write_mode}, batch_size={spec.volume_controls.batch_size})",
        )

        # Ensure pipeline-level cloud adapter is valid even when connections are local/cloud
        _ = get_cloud_adapter(spec.environment)
        source = _instantiate_connector(src_conn, is_source=True)
        target = _instantiate_connector(tgt_conn, is_source=False)

        wm_col = spec.volume_controls.incremental_column
        wm_val: str | None = None
        if wm_col:
            existing_wm = db.get(WatermarkModel, pipeline_id)
            if existing_wm and existing_wm.incremental_column == wm_col:
                wm_val = existing_wm.last_value
                append_log(run, f"Resuming incremental watermark {wm_col} > {wm_val}")

        needed_cols = _compute_needed_source_columns(spec, source.supports_predicate_pushdown)
        est_total = source.estimate_row_count(
            spec.source_entity,
            filters=spec.filters if source.supports_predicate_pushdown else None,
            watermark_col=wm_col if source.supports_predicate_pushdown else None,
            watermark_val=wm_val if source.supports_predicate_pushdown else None,
        )
        max_limit = spec.volume_controls.max_rows_limit
        if max_limit is not None:
            est_total = min(est_total, max_limit) if est_total is not None else max_limit

        if source.supports_predicate_pushdown:
            append_log(
                run,
                f"SQL predicate pushdown enabled ({len(spec.filters)} filter rule(s)).",
            )
        else:
            append_log(
                run,
                f"In-flight PyArrow filtering enabled ({len(spec.filters)} filter rule(s)).",
            )

        t_start = time.monotonic()
        rows_read = 0
        rows_filtered_in = 0
        rows_written = 0
        batches_processed = 0
        max_wm_seen: str | None = wm_val
        rate_limit = spec.volume_controls.rate_limit_rows_per_sec

        for raw_chunk in source.stream_batches(
            entity=spec.source_entity,
            columns=needed_cols,
            filters=spec.filters if source.supports_predicate_pushdown else None,
            batch_size=spec.volume_controls.batch_size,
            watermark_col=wm_col if source.supports_predicate_pushdown else None,
            watermark_val=wm_val if source.supports_predicate_pushdown else None,
        ):
            if raw_chunk.num_rows == 0:
                continue

            rows_read += raw_chunk.num_rows

            # Apply in-flight filters for non-pushdown sources (and incremental watermark if needed)
            effective_filters = list(spec.filters) if not source.supports_predicate_pushdown else []
            if not source.supports_predicate_pushdown and wm_col and wm_val is not None:
                effective_filters.append(FilterRule(column=wm_col, operator=">", value=wm_val))

            filtered_chunk = (
                apply_filters(raw_chunk, effective_filters) if effective_filters else raw_chunk
            )
            if filtered_chunk.num_rows == 0:
                continue

            if max_limit is not None:
                remaining = max_limit - rows_filtered_in
                if remaining <= 0:
                    break
                if filtered_chunk.num_rows > remaining:
                    filtered_chunk = filtered_chunk.slice(0, remaining)

            chunk_wm = _extract_max_watermark(filtered_chunk, wm_col)
            if chunk_wm is not None and (max_wm_seen is None or str(chunk_wm) > str(max_wm_seen)):
                max_wm_seen = str(chunk_wm)

            transformed = transform_table(filtered_chunk, spec.column_mappings)
            written = target.write_chunk(
                entity=spec.target_entity,
                table=transformed,
                mode=spec.write_mode,
                primary_keys=spec.primary_keys,
                partition_by=spec.volume_controls.partition_by,
            )

            rows_filtered_in += filtered_chunk.num_rows
            rows_written += written
            batches_processed += 1

            # Rate limiting backpressure using monotonic clock
            if rate_limit and rate_limit > 0:
                expected_elapsed = rows_written / rate_limit
                actual_elapsed = time.monotonic() - t_start
                sleep_for = expected_elapsed - actual_elapsed
                if sleep_for > 0:
                    if sleep_for > 0.05:
                        append_log(
                            run,
                            f"Throttling batch #{batches_processed} for {sleep_for:.2f}s (cap {rate_limit:.0f} rows/s)",
                        )
                    time.sleep(sleep_for)

            elapsed = max(time.monotonic() - t_start, 0.001)
            run.rows_read = rows_read
            run.rows_filtered_in = rows_filtered_in
            run.rows_written = rows_written
            run.batches_processed = batches_processed
            run.throughput_rows_per_sec = round(rows_written / elapsed, 2)
            run.last_watermark = max_wm_seen
            if est_total and est_total > 0:
                run.progress_pct = round(min(99.0, (rows_filtered_in / est_total) * 100.0), 1)
            append_log(
                run,
                f"Batch #{batches_processed}: read={raw_chunk.num_rows}, kept={filtered_chunk.num_rows}, written={written} (total={rows_written})",
            )

            if max_limit is not None and rows_filtered_in >= max_limit:
                append_log(run, f"Reached max_rows_limit={max_limit}. Stopping stream.")
                break

        target.finalize()
        if wm_col and max_wm_seen is not None:
            wm_row = db.get(WatermarkModel, pipeline_id)
            if wm_row:
                wm_row.incremental_column = wm_col
                wm_row.last_value = str(max_wm_seen)
            else:
                db.add(
                    WatermarkModel(
                        pipeline_id=pipeline_id,
                        incremental_column=wm_col,
                        last_value=str(max_wm_seen),
                    )
                )
            db.commit()
            append_log(run, f"Persisted watermark {wm_col}={max_wm_seen}")

        total_elapsed = max(time.monotonic() - t_start, 0.001)
        run.status = "completed"
        run.progress_pct = 100.0
        run.throughput_rows_per_sec = round(rows_written / total_elapsed, 2)
        run.completed_at = _utcnow()
        append_log(
            run,
            f"Pipeline completed: {rows_written} rows written in {total_elapsed:.2f}s ({run.throughput_rows_per_sec:.1f} rows/s).",
        )
    except Exception as exc:
        if target is not None:
            try:
                target.finalize()
            except Exception:
                pass
        run.status = "failed"
        run.error_message = str(exc)
        run.completed_at = _utcnow()
        append_log(run, f"ERROR: {exc}")
    finally:
        db.close()
