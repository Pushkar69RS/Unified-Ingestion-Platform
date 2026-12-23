"""Control Plane CRUD, testing, and schema discovery routes for Connections."""

from __future__ import annotations

import json
import time
from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.cloud.providers import get_cloud_adapter
from app.connectors import ConnectorRegistry
from app.database import ConnectionModel, PipelineModel, get_db
from app.schemas import (
    ColumnMetadata,
    ConnectionCreate,
    ConnectionResponse,
    ConnectionTestResult,
    ConnectionUpdate,
)

router = APIRouter(prefix="/api/connections", tags=["connections"])


def _to_response(model: ConnectionModel) -> ConnectionResponse:
    adapter = get_cloud_adapter(model.environment)
    secrets = adapter.decrypt_secrets_blob(model.encrypted_secrets or "")
    return ConnectionResponse(
        id=model.id,
        name=model.name,
        connector_type=model.connector_type,
        environment=model.environment,  # type: ignore[arg-type]
        config=json.loads(model.config_json or "{}"),
        has_secrets=bool(secrets),
        secret_keys=sorted(secrets.keys()),
        created_at=model.created_at,
        updated_at=model.updated_at,
    )


def _instantiate_for_discovery(
    connector_type: str, environment: str, config: dict, secrets: dict[str, str]
):
    adapter = get_cloud_adapter(environment)
    if connector_type.lower() in ConnectorRegistry.list_source_types():
        return ConnectorRegistry.get_source(connector_type, config, secrets, adapter)
    if connector_type.lower() in ConnectorRegistry.list_target_types():
        return ConnectorRegistry.get_target(connector_type, config, secrets, adapter)
    raise HTTPException(
        status_code=400, detail=f"Unsupported connector_type: {connector_type}"
    )


@router.get("/types")
def list_connector_types():
    """Return available pluggable source and target connector types."""
    return {
        "sources": ConnectorRegistry.list_source_types(),
        "targets": ConnectorRegistry.list_target_types(),
    }


@router.get("", response_model=list[ConnectionResponse])
def list_connections(db: Session = Depends(get_db)):
    rows = db.query(ConnectionModel).order_by(ConnectionModel.created_at.asc()).all()
    return [_to_response(r) for r in rows]


@router.post("", response_model=ConnectionResponse, status_code=status.HTTP_201_CREATED)
def create_connection(payload: ConnectionCreate, db: Session = Depends(get_db)):
    adapter = get_cloud_adapter(payload.environment)
    encrypted = adapter.encrypt_secrets_blob(payload.secrets)
    model = ConnectionModel(
        name=payload.name,
        connector_type=payload.connector_type.lower(),
        environment=payload.environment,
        config_json=json.dumps(payload.config),
        encrypted_secrets=encrypted,
    )
    db.add(model)
    try:
        db.commit()
    except IntegrityError as exc:
        db.rollback()
        raise HTTPException(
            status_code=409, detail=f"Connection '{payload.name}' already exists."
        ) from exc
    db.refresh(model)
    return _to_response(model)


@router.put("/{connection_id}", response_model=ConnectionResponse)
def update_connection(
    connection_id: str, payload: ConnectionUpdate, db: Session = Depends(get_db)
):
    model = db.get(ConnectionModel, connection_id)
    if not model:
        raise HTTPException(status_code=404, detail="Connection not found.")

    if payload.name is not None:
        model.name = payload.name
    if payload.connector_type is not None:
        model.connector_type = payload.connector_type.lower()
    if payload.environment is not None:
        model.environment = payload.environment
    if payload.config is not None:
        model.config_json = json.dumps(payload.config)
    if payload.secrets is not None:
        adapter = get_cloud_adapter(model.environment)
        model.encrypted_secrets = adapter.encrypt_secrets_blob(payload.secrets)

    try:
        db.commit()
    except IntegrityError as exc:
        db.rollback()
        raise HTTPException(
            status_code=409, detail="Connection name conflict."
        ) from exc
    db.refresh(model)
    return _to_response(model)


@router.delete("/{connection_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_connection(connection_id: str, db: Session = Depends(get_db)):
    model = db.get(ConnectionModel, connection_id)
    if not model:
        raise HTTPException(status_code=404, detail="Connection not found.")

    in_use = (
        db.query(PipelineModel)
        .filter(
            (PipelineModel.source_connection_id == connection_id)
            | (PipelineModel.target_connection_id == connection_id)
        )
        .first()
    )
    if in_use:
        raise HTTPException(
            status_code=409,
            detail=f"Connection is referenced by pipeline '{in_use.name}'.",
        )
    db.delete(model)
    db.commit()


@router.post("/test-inline", response_model=ConnectionTestResult)
def test_inline_connection(payload: ConnectionCreate):
    """Test an unsaved connection payload directly from the UI."""
    t0 = time.perf_counter()
    try:
        connector = _instantiate_for_discovery(
            payload.connector_type, payload.environment, payload.config, payload.secrets
        )
        ok = connector.test_connection()
        latency = round((time.perf_counter() - t0) * 1000.0, 2)
        return ConnectionTestResult(
            success=ok,
            message="Connection verified successfully." if ok else (connector.last_error or "Connection check failed."),
            latency_ms=latency,
        )
    except Exception as exc:
        latency = round((time.perf_counter() - t0) * 1000.0, 2)
        return ConnectionTestResult(success=False, message=str(exc), latency_ms=latency)


@router.post("/{connection_id}/test", response_model=ConnectionTestResult)
def test_saved_connection(connection_id: str, db: Session = Depends(get_db)):
    model = db.get(ConnectionModel, connection_id)
    if not model:
        raise HTTPException(status_code=404, detail="Connection not found.")

    adapter = get_cloud_adapter(model.environment)
    config = json.loads(model.config_json or "{}")
    secrets = adapter.decrypt_secrets_blob(model.encrypted_secrets or "")
    t0 = time.perf_counter()
    try:
        connector = _instantiate_for_discovery(
            model.connector_type, model.environment, config, secrets
        )
        ok = connector.test_connection()
        latency = round((time.perf_counter() - t0) * 1000.0, 2)
        return ConnectionTestResult(
            success=ok,
            message="Connection verified successfully." if ok else (connector.last_error or "Connection check failed."),
            latency_ms=latency,
        )
    except Exception as exc:
        latency = round((time.perf_counter() - t0) * 1000.0, 2)
        return ConnectionTestResult(success=False, message=str(exc), latency_ms=latency)


@router.get("/{connection_id}/entities", response_model=list[str])
def discover_entities(connection_id: str, db: Session = Depends(get_db)):
    model = db.get(ConnectionModel, connection_id)
    if not model:
        raise HTTPException(status_code=404, detail="Connection not found.")
    if model.connector_type.lower() not in ConnectorRegistry.list_source_types():
        raise HTTPException(
            status_code=400, detail=f"Connector '{model.connector_type}' does not support source discovery."
        )

    adapter = get_cloud_adapter(model.environment)
    config = json.loads(model.config_json or "{}")
    secrets = adapter.decrypt_secrets_blob(model.encrypted_secrets or "")
    source = ConnectorRegistry.get_source(model.connector_type, config, secrets, adapter)
    try:
        return source.discover_entities()
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Discovery failed: {exc}") from exc


@router.get("/{connection_id}/schema", response_model=list[ColumnMetadata])
def discover_schema_query(
    connection_id: str,
    entity: str = Query(..., min_length=1),
    db: Session = Depends(get_db),
):
    model = db.get(ConnectionModel, connection_id)
    if not model:
        raise HTTPException(status_code=404, detail="Connection not found.")
    adapter = get_cloud_adapter(model.environment)
    config = json.loads(model.config_json or "{}")
    secrets = adapter.decrypt_secrets_blob(model.encrypted_secrets or "")
    source = ConnectorRegistry.get_source(model.connector_type, config, secrets, adapter)
    try:
        return source.discover_schema(entity)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Schema inspection failed: {exc}") from exc
