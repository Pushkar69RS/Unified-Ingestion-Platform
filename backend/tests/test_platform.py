"""Comprehensive tests for Control Plane, Cloud Adapters, Connectors, Transformer, and Runner."""

from __future__ import annotations

import sqlite3
import time
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
from fastapi.testclient import TestClient

from app.cloud.providers import (
    AWSCloudAdapter,
    AzureCloudAdapter,
    LocalCloudAdapter,
    get_cloud_adapter,
)
from app.connectors import ConnectorRegistry
from app.database import init_db
from app.engine.transformer import apply_filters, transform_table
from app.main import app
from app.schemas import ColumnMapping, FilterRule
from app.seed import seed_demo_data


def test_cloud_adapters_and_secrets(monkeypatch):
    local = get_cloud_adapter("local")
    assert isinstance(local, LocalCloudAdapter)
    blob = local.encrypt_secrets_blob({"api_key": "super-secret"})
    assert "super-secret" not in blob
    assert local.decrypt_secrets_blob(blob) == {"api_key": "super-secret"}

    aws = get_cloud_adapter("aws")
    assert isinstance(aws, AWSCloudAdapter)
    assert (
        aws.normalize_uri("s3://my-bucket/raw", "products", "part.parquet")
        == "s3://my-bucket/raw/products/part.parquet"
    )
    monkeypatch.setenv("AWS_SECRET_CATALOG_TOKEN", "aws-tok-123")
    assert aws.get_secret("catalog-token") == "aws-tok-123"

    azure = get_cloud_adapter("azure")
    assert isinstance(azure, AzureCloudAdapter)
    assert (
        azure.normalize_uri("abfs://lake@acct.dfs.core.windows.net", "curated")
        == "abfs://lake@acct.dfs.core.windows.net/curated"
    )
    monkeypatch.setenv("AZURE_SECRET_KV_TOKEN", "az-tok-456")
    assert azure.get_secret("kv-token") == "az-tok-456"


def test_connector_registry_contains_builtin_connectors():
    assert set(ConnectorRegistry.list_source_types()) >= {
        "sqlite",
        "postgres",
        "file_lake",
        "rest_api",
    }
    assert set(ConnectorRegistry.list_target_types()) >= {
        "sqlite",
        "postgres",
        "file_lake",
    }


def test_pyarrow_transformer_filters_casts_defaults():
    tbl = pa.table(
        {
            "product_id": [1, 2, 3, 4],
            "name": ["Pro Monitor", "Basic Cable", "Pro Headset", "Budget Mouse"],
            "category": ["Electronics", "Electronics", "Audio", "Electronics"],
            "price_usd": [399.5, 9.99, 149.0, 19.0],
            "is_active": [1, 1, 0, 1],
            "updated_at": [
                "2026-10-01T10:00:00Z",
                "2026-10-02T10:00:00Z",
                "2026-10-03T10:00:00Z",
                None,
            ],
        }
    )

    filters = [
        FilterRule(column="category", operator="in", value=["Electronics", "Audio"]),
        FilterRule(column="price_usd", operator=">=", value=20.0),
        FilterRule(column="name", operator="contains", value="pro"),
    ]
    filtered = apply_filters(tbl, filters)
    assert filtered.num_rows == 2
    assert filtered["product_id"].to_pylist() == [1, 3]

    mappings = [
        ColumnMapping(
            source_column="product_id",
            target_column="id",
            target_type="int64",
            selected=True,
        ),
        ColumnMapping(
            source_column="price_usd",
            target_column="price_dec",
            target_type="decimal",
            selected=True,
        ),
        ColumnMapping(
            source_column="is_active",
            target_column="active_flag",
            target_type="bool",
            selected=True,
        ),
        ColumnMapping(
            source_column="updated_at",
            target_column="updated_ts",
            target_type="timestamp",
            selected=True,
        ),
        ColumnMapping(
            source_column="missing_col",
            target_column="tenant",
            target_type="string",
            selected=True,
            default_value="retail-us",
        ),
    ]
    out = transform_table(filtered, mappings)
    assert out.column_names == ["id", "price_dec", "active_flag", "updated_ts", "tenant"]
    assert pa.types.is_decimal(out.schema.field("price_dec").type)
    assert pa.types.is_boolean(out.schema.field("active_flag").type)
    assert pa.types.is_timestamp(out.schema.field("updated_ts").type)
    assert out["tenant"].to_pylist() == ["retail-us", "retail-us"]


def test_api_seed_preview_and_pipeline_execution(tmp_path: Path):
    init_db()
    seed_demo_data()

    with TestClient(app) as client:
        # 1. Connections & discovery
        conns = client.get("/api/connections").json()
        assert len(conns) >= 4
        sqlite_src = next(c for c in conns if c["connector_type"] == "sqlite")

        entities = client.get(f"/api/connections/{sqlite_src['id']}/entities").json()
        assert "products" in entities

        schema = client.get(
            f"/api/connections/{sqlite_src['id']}/schema", params={"entity": "products"}
        ).json()
        col_names = {c["name"] for c in schema}
        assert {"product_id", "sku", "category", "price_usd", "updated_at"} <= col_names

        # 2. Create a temporary Parquet target connection in tmp_path
        uid = uuid4().hex[:8]
        target_dir = tmp_path / "lake_out"
        tgt_resp = client.post(
            "/api/connections",
            json={
                "name": f"Test Lake {uid}",
                "connector_type": "file_lake",
                "environment": "local",
                "config": {"base_uri": str(target_dir), "file_format": "parquet"},
                "secrets": {},
            },
        )
        assert tgt_resp.status_code == 201
        tgt_conn = tgt_resp.json()

        # 3. Preview with predicate pushdown & transforms
        spec = {
            "name": f"Test Catalog Pipeline {uid}",
            "description": "Test run",
            "environment": "local",
            "source_connection_id": sqlite_src["id"],
            "source_entity": "products",
            "target_connection_id": tgt_conn["id"],
            "target_entity": "products_curated",
            "write_mode": "overwrite",
            "primary_keys": ["product_id"],
            "column_mappings": [
                {
                    "source_column": "product_id",
                    "target_column": "product_id",
                    "target_type": "int64",
                    "selected": True,
                },
                {
                    "source_column": "sku",
                    "target_column": "sku",
                    "target_type": "string",
                    "selected": True,
                },
                {
                    "source_column": "category",
                    "target_column": "category",
                    "target_type": "string",
                    "selected": True,
                },
                {
                    "source_column": "price_usd",
                    "target_column": "price_usd",
                    "target_type": "float64",
                    "selected": True,
                },
                {
                    "source_column": "updated_at",
                    "target_column": "updated_at",
                    "target_type": "timestamp",
                    "selected": True,
                },
            ],
            "filters": [
                {"column": "category", "operator": "==", "value": "Electronics"},
                {"column": "price_usd", "operator": ">=", "value": 100},
            ],
            "volume_controls": {
                "batch_size": 75,
                "max_rows_limit": 120,
                "rate_limit_rows_per_sec": None,
                "incremental_column": "updated_at",
                "partition_by": ["category"],
            },
        }
        prev = client.post("/api/pipelines/preview", json={"spec": spec, "limit": 25})
        assert prev.status_code == 200
        prev_data = prev.json()
        assert prev_data["pushdown_used"] is True
        assert "WHERE" in (prev_data["pushdown_sql"] or "")
        assert 1 <= prev_data["total_sampled"] <= 25
        assert all(
            r["category"] == "Electronics" and r["price_usd"] >= 100
            for r in prev_data["rows"]
        )

        # 4. Create & run pipeline
        created = client.post("/api/pipelines", json=spec)
        assert created.status_code == 201
        pipe_id = created.json()["id"]

        run_resp = client.post(f"/api/pipelines/{pipe_id}/run")
        assert run_resp.status_code == 202
        run_id = run_resp.json()["id"]

        status_resp = client.get(f"/api/runs/{run_id}").json()
        assert status_resp["status"] == "completed"
        assert status_resp["rows_written"] == 120
        assert status_resp["progress_pct"] == 100.0
        assert status_resp["last_watermark"] is not None

        # Verify partitioned Parquet output exists
        part_files = list(
            (target_dir / "products_curated" / "category=Electronics").glob("*.parquet")
        )
        assert len(part_files) >= 1
        written_rows = sum(pq.read_table(f).num_rows for f in part_files)
        assert written_rows == 120

        # Cleanup
        client.delete(f"/api/pipelines/{pipe_id}")
        client.delete(f"/api/connections/{tgt_conn['id']}")


def test_file_lake_inflight_filter_and_sqlite_upsert_with_watermark(tmp_path: Path):
    init_db()
    seed_demo_data()

    with TestClient(app) as client:
        conns = client.get("/api/connections").json()
        csv_src = next(
            c for c in conns if c["connector_type"] == "file_lake" and "Incoming" in c["name"]
        )

        uid = uuid4().hex[:8]
        sqlite_target_path = tmp_path / "upsert_target.db"
        tgt_resp = client.post(
            "/api/connections",
            json={
                "name": f"SQLite Upsert Target {uid}",
                "connector_type": "sqlite",
                "environment": "local",
                "config": {"database_path": str(sqlite_target_path)},
                "secrets": {},
            },
        )
        assert tgt_resp.status_code == 201
        tgt_conn = tgt_resp.json()

        spec = {
            "name": f"CSV Lake -> SQLite Upsert {uid}",
            "description": "In-flight Arrow filter + SQLite upsert + rate limit",
            "environment": "local",
            "source_connection_id": csv_src["id"],
            "source_entity": "products_feed.csv",
            "target_connection_id": tgt_conn["id"],
            "target_entity": "curated_products_sql",
            "write_mode": "upsert",
            "primary_keys": ["product_id"],
            "column_mappings": [
                {
                    "source_column": "product_id",
                    "target_column": "product_id",
                    "target_type": "int64",
                    "selected": True,
                },
                {
                    "source_column": "sku",
                    "target_column": "sku",
                    "target_type": "string",
                    "selected": True,
                },
                {
                    "source_column": "category",
                    "target_column": "category",
                    "target_type": "string",
                    "selected": True,
                },
                {
                    "source_column": "price_usd",
                    "target_column": "price_usd",
                    "target_type": "float64",
                    "selected": True,
                },
                {
                    "source_column": "updated_at",
                    "target_column": "updated_at",
                    "target_type": "string",
                    "selected": True,
                },
            ],
            "filters": [
                {"column": "category", "operator": "==", "value": "Books"},
            ],
            "volume_controls": {
                "batch_size": 25,
                "max_rows_limit": 30,
                "rate_limit_rows_per_sec": 300.0,
                "incremental_column": "updated_at",
                "partition_by": [],
            },
        }

        # Preview uses in-flight PyArrow filtering (no SQL pushdown)
        prev = client.post("/api/pipelines/preview", json={"spec": spec, "limit": 10}).json()
        assert prev["pushdown_used"] is False
        assert len(prev["rows"]) == 10
        assert all(r["category"] == "Books" for r in prev["rows"])

        created = client.post("/api/pipelines", json=spec).json()
        pipe_id = created["id"]

        t0 = time.monotonic()
        run1 = client.post(f"/api/pipelines/{pipe_id}/run").json()
        elapsed = time.monotonic() - t0
        run1_detail = client.get(f"/api/runs/{run1['id']}").json()
        assert run1_detail["status"] == "completed"
        assert run1_detail["rows_written"] == 30
        assert elapsed >= 0.05  # rate limiter engaged across batches

        # Second incremental run picks up only rows > saved watermark
        run2 = client.post(f"/api/pipelines/{pipe_id}/run").json()
        run2_detail = client.get(f"/api/runs/{run2['id']}").json()
        assert run2_detail["status"] == "completed"
        assert run2_detail["rows_written"] > 0

        # Verify SQLite table has deduplicated primary keys
        conn = sqlite3.connect(sqlite_target_path)
        count = conn.execute("SELECT COUNT(*) FROM curated_products_sql").fetchone()[0]
        conn.close()
        assert count == run1_detail["rows_written"] + run2_detail["rows_written"]

        client.delete(f"/api/pipelines/{pipe_id}")
        client.delete(f"/api/connections/{tgt_conn['id']}")
