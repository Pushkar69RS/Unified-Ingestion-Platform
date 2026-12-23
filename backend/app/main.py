"""FastAPI application entrypoint, CORS, mock catalog API, and startup seeding."""

from __future__ import annotations

import os
import sqlite3
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from app.database import init_db
from app.routers.connections import router as connections_router
from app.routers.pipelines import router as pipelines_router
from app.seed import CATALOG_DB_PATH, seed_demo_data


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    seed_demo_data()
    yield


app = FastAPI(
    title="Unified Data Ingestion Platform",
    description="Cloud-agnostic Control Plane (FastAPI + SQLite) & Streaming PyArrow Data Plane.",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:5173",
        "http://127.0.0.1:5173",
        "http://localhost:3000",
        "*",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(connections_router)
app.include_router(pipelines_router)


@app.get("/api/health")
def health_check():
    return {"status": "ok", "engine": "pyarrow-streaming"}


@app.get("/api/mock-catalog/products")
def mock_catalog_products(
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=100, ge=1, le=500),
    updated_after: str | None = None,
):
    """Built-in paginated Product Catalog REST endpoint for testing the rest_api connector."""
    offset = (page - 1) * page_size
    conn = sqlite3.connect(CATALOG_DB_PATH)
    conn.row_factory = sqlite3.Row
    try:
        if updated_after:
            rows = conn.execute(
                "SELECT * FROM products WHERE updated_at > ? ORDER BY updated_at ASC LIMIT ? OFFSET ?",
                (updated_after, page_size, offset),
            ).fetchall()
            total = conn.execute(
                "SELECT COUNT(*) FROM products WHERE updated_at > ?", (updated_after,)
            ).fetchone()[0]
        else:
            rows = conn.execute(
                "SELECT * FROM products ORDER BY product_id ASC LIMIT ? OFFSET ?",
                (page_size, offset),
            ).fetchall()
            total = conn.execute("SELECT COUNT(*) FROM products").fetchone()[0]
        return {
            "page": page,
            "page_size": page_size,
            "total": total,
            "items": [dict(r) for r in rows],
        }
    finally:
        conn.close()


# Serve built React SPA when deployed as a single unified service (e.g., Render / Docker)
_env_dist = os.getenv("FRONTEND_DIST_DIR")
_default_dist = Path(__file__).resolve().parents[2] / "frontend" / "dist"
FRONTEND_DIST_DIR = Path(_env_dist) if _env_dist else _default_dist

if FRONTEND_DIST_DIR.exists() and (FRONTEND_DIST_DIR / "index.html").is_file():
    assets_dir = FRONTEND_DIST_DIR / "assets"
    if assets_dir.exists():
        app.mount("/assets", StaticFiles(directory=assets_dir), name="assets")

    @app.get("/{full_path:path}", include_in_schema=False)
    def serve_spa(full_path: str):
        if full_path.startswith("api/"):
            raise HTTPException(status_code=404, detail="Not found")
        candidate = FRONTEND_DIST_DIR / full_path
        if full_path and candidate.is_file():
            return FileResponse(candidate)
        return FileResponse(FRONTEND_DIST_DIR / "index.html")
