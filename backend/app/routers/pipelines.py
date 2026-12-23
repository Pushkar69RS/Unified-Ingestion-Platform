"""Control Plane CRUD, dry-run preview, async execution, and telemetry routes for Pipelines."""

from __future__ import annotations

import json
from uuid import uuid4

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, status
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.database import (
    ConnectionModel,
    PipelineModel,
    PipelineRunModel,
    WatermarkModel,
    get_db,
)
from app.engine.runner import execute_pipeline_run, preview_pipeline
from app.schemas import (
    ColumnMapping,
    FilterRule,
    PipelineResponse,
    PipelineRunResponse,
    PipelineSpec,
    PipelineUpdate,
    PreviewRequest,
    PreviewResponse,
    VolumeControls,
)

router = APIRouter(tags=["pipelines"])


def _to_pipeline_response(model: PipelineModel) -> PipelineResponse:
    return PipelineResponse(
        id=model.id,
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
        created_at=model.created_at,
        updated_at=model.updated_at,
    )


def _to_run_response(run: PipelineRunModel) -> PipelineRunResponse:
    duration = 0.0
    if run.started_at and run.completed_at:
        duration = round((run.completed_at - run.started_at).total_seconds(), 2)
    return PipelineRunResponse(
        id=run.id,
        pipeline_id=run.pipeline_id,
        pipeline_name=run.pipeline_name,
        environment=run.environment,  # type: ignore[arg-type]
        status=run.status,  # type: ignore[arg-type]
        rows_read=run.rows_read,
        rows_filtered_in=run.rows_filtered_in,
        rows_written=run.rows_written,
        batches_processed=run.batches_processed,
        throughput_rows_per_sec=run.throughput_rows_per_sec,
        last_watermark=run.last_watermark,
        progress_pct=run.progress_pct,
        started_at=run.started_at,
        completed_at=run.completed_at,
        duration_seconds=max(duration, 0.0),
        error_message=run.error_message,
        logs=json.loads(run.logs_json or "[]"),
    )


@router.get("/api/pipelines", response_model=list[PipelineResponse])
def list_pipelines(db: Session = Depends(get_db)):
    rows = db.query(PipelineModel).order_by(PipelineModel.updated_at.desc()).all()
    return [_to_pipeline_response(r) for r in rows]


@router.get("/api/pipelines/{pipeline_id}", response_model=PipelineResponse)
def get_pipeline(pipeline_id: str, db: Session = Depends(get_db)):
    model = db.get(PipelineModel, pipeline_id)
    if not model:
        raise HTTPException(status_code=404, detail="Pipeline not found.")
    return _to_pipeline_response(model)


@router.post("/api/pipelines", response_model=PipelineResponse, status_code=status.HTTP_201_CREATED)
def create_pipeline(payload: PipelineSpec, db: Session = Depends(get_db)):
    if not db.get(ConnectionModel, payload.source_connection_id):
        raise HTTPException(status_code=404, detail="Source connection not found.")
    if not db.get(ConnectionModel, payload.target_connection_id):
        raise HTTPException(status_code=404, detail="Target connection not found.")

    model = PipelineModel(
        name=payload.name,
        description=payload.description,
        environment=payload.environment,
        source_connection_id=payload.source_connection_id,
        source_entity=payload.source_entity,
        target_connection_id=payload.target_connection_id,
        target_entity=payload.target_entity,
        write_mode=payload.write_mode,
        primary_keys_json=json.dumps(payload.primary_keys),
        column_mappings_json=json.dumps([m.model_dump() for m in payload.column_mappings]),
        filters_json=json.dumps([f.model_dump() for f in payload.filters]),
        volume_controls_json=json.dumps(payload.volume_controls.model_dump()),
    )
    db.add(model)
    try:
        db.commit()
    except IntegrityError as exc:
        db.rollback()
        raise HTTPException(
            status_code=409, detail=f"Pipeline '{payload.name}' already exists."
        ) from exc
    db.refresh(model)
    return _to_pipeline_response(model)


@router.put("/api/pipelines/{pipeline_id}", response_model=PipelineResponse)
def update_pipeline(
    pipeline_id: str, payload: PipelineUpdate, db: Session = Depends(get_db)
):
    model = db.get(PipelineModel, pipeline_id)
    if not model:
        raise HTTPException(status_code=404, detail="Pipeline not found.")

    if payload.name is not None:
        model.name = payload.name
    if payload.description is not None:
        model.description = payload.description
    if payload.environment is not None:
        model.environment = payload.environment
    if payload.source_connection_id is not None:
        if not db.get(ConnectionModel, payload.source_connection_id):
            raise HTTPException(status_code=404, detail="Source connection not found.")
        model.source_connection_id = payload.source_connection_id
    if payload.source_entity is not None:
        model.source_entity = payload.source_entity
    if payload.target_connection_id is not None:
        if not db.get(ConnectionModel, payload.target_connection_id):
            raise HTTPException(status_code=404, detail="Target connection not found.")
        model.target_connection_id = payload.target_connection_id
    if payload.target_entity is not None:
        model.target_entity = payload.target_entity
    if payload.write_mode is not None:
        model.write_mode = payload.write_mode
    if payload.primary_keys is not None:
        model.primary_keys_json = json.dumps(payload.primary_keys)
    if payload.column_mappings is not None:
        model.column_mappings_json = json.dumps(
            [m.model_dump() for m in payload.column_mappings]
        )
    if payload.filters is not None:
        model.filters_json = json.dumps([f.model_dump() for f in payload.filters])
    if payload.volume_controls is not None:
        model.volume_controls_json = json.dumps(payload.volume_controls.model_dump())

    try:
        db.commit()
    except IntegrityError as exc:
        db.rollback()
        raise HTTPException(status_code=409, detail="Pipeline name conflict.") from exc
    db.refresh(model)
    return _to_pipeline_response(model)


@router.delete("/api/pipelines/{pipeline_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_pipeline(pipeline_id: str, db: Session = Depends(get_db)):
    model = db.get(PipelineModel, pipeline_id)
    if not model:
        raise HTTPException(status_code=404, detail="Pipeline not found.")
    db.delete(model)
    db.commit()


@router.post("/api/pipelines/preview", response_model=PreviewResponse)
def preview_pipeline_endpoint(payload: PreviewRequest, db: Session = Depends(get_db)):
    """Execute a live 100-row dry-run preview without mutating any target."""
    if payload.spec is not None:
        spec = payload.spec
    elif payload.pipeline_id:
        model = db.get(PipelineModel, payload.pipeline_id)
        if not model:
            raise HTTPException(status_code=404, detail="Pipeline not found.")
        resp = _to_pipeline_response(model)
        spec = PipelineSpec(**resp.model_dump(exclude={"id", "created_at", "updated_at"}))
    else:
        raise HTTPException(
            status_code=400, detail="Provide either 'pipeline_id' or inline 'spec'."
        )

    try:
        return preview_pipeline(db, spec, limit=payload.limit)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Preview failed: {exc}") from exc


@router.post(
    "/api/pipelines/{pipeline_id}/run",
    response_model=PipelineRunResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
def launch_pipeline(
    pipeline_id: str,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
):
    model = db.get(PipelineModel, pipeline_id)
    if not model:
        raise HTTPException(status_code=404, detail="Pipeline not found.")

    run_id = str(uuid4())
    run = PipelineRunModel(
        id=run_id,
        pipeline_id=model.id,
        pipeline_name=model.name,
        environment=model.environment,
        status="pending",
        logs_json=json.dumps(["Queued pipeline execution job..."]),
    )
    db.add(run)
    db.commit()
    db.refresh(run)

    background_tasks.add_task(execute_pipeline_run, run_id, model.id)
    return _to_run_response(run)


@router.get("/api/pipelines/{pipeline_id}/watermark")
def get_pipeline_watermark(pipeline_id: str, db: Session = Depends(get_db)):
    wm = db.get(WatermarkModel, pipeline_id)
    if not wm:
        return {"pipeline_id": pipeline_id, "incremental_column": None, "last_value": None}
    return {
        "pipeline_id": wm.pipeline_id,
        "incremental_column": wm.incremental_column,
        "last_value": wm.last_value,
        "updated_at": wm.updated_at,
    }


@router.delete("/api/pipelines/{pipeline_id}/watermark", status_code=status.HTTP_204_NO_CONTENT)
def reset_pipeline_watermark(pipeline_id: str, db: Session = Depends(get_db)):
    wm = db.get(WatermarkModel, pipeline_id)
    if wm:
        db.delete(wm)
        db.commit()


@router.get("/api/runs", response_model=list[PipelineRunResponse])
def list_runs(limit: int = 50, db: Session = Depends(get_db)):
    rows = (
        db.query(PipelineRunModel)
        .order_by(PipelineRunModel.started_at.desc().nulls_first())
        .limit(limit)
        .all()
    )
    return [_to_run_response(r) for r in rows]


@router.get("/api/runs/{run_id}", response_model=PipelineRunResponse)
def get_run_status(run_id: str, db: Session = Depends(get_db)):
    run = db.get(PipelineRunModel, run_id)
    if not run:
        raise HTTPException(status_code=404, detail="Pipeline run not found.")
    return _to_run_response(run)
