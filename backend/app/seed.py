"""Seeds a realistic 2,500-row Product Catalog database, lake feed, and starter connections."""

from __future__ import annotations

import json
import os
import random
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.csv as pa_csv
import pyarrow.parquet as pq
from sqlalchemy.orm import Session

from app.database import ConnectionModel, DATA_DIR, PipelineModel, SessionLocal

CATALOG_DB_PATH = DATA_DIR / "product_catalog_source.db"
LAKE_INCOMING_DIR = DATA_DIR / "lake_incoming"
LAKE_OUTPUT_DIR = DATA_DIR / "lake_output"

CATEGORIES = [
    ("Electronics", "ELEC", ["ApexTech", "NovaCore", "VoltEdge", "LumenAudio"]),
    ("Home & Kitchen", "HOME", ["HearthCraft", "PureBrew", "AeroLiving", "ChefForge"]),
    ("Apparel", "APRL", ["NorthThread", "UrbanWeave", "PeakFit", "SilkRoad"]),
    ("Sports & Outdoors", "SPRT", ["TrailPeak", "HydroForce", "SummitGear", "StridePro"]),
    ("Beauty", "BETY", ["AuraGlow", "BotaniPure", "VelvetLab", "DermaLeaf"]),
    ("Books", "BOOK", ["MeridianPress", "AtlasPrint", "VertexEdu", "FolioHouse"]),
    ("Industrial", "INDL", ["TitanTorque", "SteelGrid", "ProGauge", "WeldMax"]),
    ("Toys & Games", "TOYS", ["PlayCraft", "BrainSpark", "PixelBlocks", "WonderKit"]),
]

ADJECTIVES = [
    "Pro", "Ultra", "Compact", "Wireless", "Ergonomic", "Precision",
    "Essential", "Modular", "Smart", "Eco", "Heavy-Duty", "Signature",
]

NOUNS_BY_CAT = {
    "Electronics": ["Monitor", "Headphones", "Docking Station", "SSD Drive", "Webcam", "Keyboard"],
    "Home & Kitchen": ["Espresso Maker", "Air Purifier", "Cast Iron Skillet", "Blender", "Kettle", "Vacuum"],
    "Apparel": ["Rain Jacket", "Merino Sweater", "Running Shorts", "Canvas Tote", "Parka", "Sneakers"],
    "Sports & Outdoors": ["Trekking Poles", "Camping Tent", "Insulated Flask", "Yoga Mat", "Kayak Paddle", "Backpack"],
    "Beauty": ["Vitamin C Serum", "Hydrating Cream", "Mineral Sunscreen", "Hair Elixir", "Cleanser", "Mask"],
    "Books": ["Data Architecture Guide", "Distributed Systems", "Cloud Economics", "ML Fieldbook", "SQL Mastery", "Design Patterns"],
    "Industrial": ["Torque Wrench", "Laser Level", "Digital Caliper", "Air Compressor", "Safety Harness", "Multimeter"],
    "Toys & Games": ["STEM Robotics Kit", "Strategy Board Game", "Magnetic Tiles", "Wooden Train Set", "Puzzle Cube", "Drone"],
}

COUNTRIES = ["US", "DE", "JP", "CN", "UK", "CA"]


def _seed_product_catalog_sqlite() -> None:
    """Create and populate the 2,500-row Product Catalog SQLite database if missing/empty."""
    CATALOG_DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(CATALOG_DB_PATH)
    try:
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS categories (
                category_id INTEGER PRIMARY KEY,
                category_name TEXT NOT NULL UNIQUE,
                code_prefix TEXT NOT NULL,
                department_owner TEXT NOT NULL
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS products (
                product_id INTEGER PRIMARY KEY,
                sku TEXT NOT NULL UNIQUE,
                name TEXT NOT NULL,
                category TEXT NOT NULL,
                brand TEXT NOT NULL,
                price_usd REAL NOT NULL,
                cost_usd REAL NOT NULL,
                stock_qty INTEGER NOT NULL,
                is_active INTEGER NOT NULL,
                rating REAL NOT NULL,
                supplier_country TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """
        )

        existing_count = cur.execute("SELECT COUNT(*) FROM products").fetchone()[0]
        if existing_count >= 2500:
            return

        cur.execute("DELETE FROM categories")
        cur.execute("DELETE FROM products")

        for idx, (cat_name, prefix, _) in enumerate(CATEGORIES, start=1):
            cur.execute(
                "INSERT INTO categories (category_id, category_name, code_prefix, department_owner) VALUES (?, ?, ?, ?)",
                (idx, cat_name, prefix, f"{prefix.lower()}-merchandising@acme.io"),
            )

        rng = random.Random(42)
        base_time = datetime(2026, 9, 15, 8, 0, 0, tzinfo=timezone.utc)
        rows = []
        for i in range(1, 2501):
            cat_name, prefix, brands = CATEGORIES[(i - 1) % len(CATEGORIES)]
            brand = rng.choice(brands)
            adj = rng.choice(ADJECTIVES)
            noun = rng.choice(NOUNS_BY_CAT[cat_name])
            sku = f"{prefix}-{i:05d}"
            name = f"{brand} {adj} {noun} #{(i % 97) + 1}"
            price = round(rng.uniform(9.5, 1499.0), 2)
            margin = rng.uniform(0.35, 0.72)
            cost = round(price * margin, 2)
            stock_qty = rng.randint(0, 850)
            is_active = 1 if rng.random() > 0.12 else 0
            rating = round(rng.uniform(2.6, 5.0), 1)
            country = rng.choice(COUNTRIES)
            updated_at = (
                base_time + timedelta(minutes=i * 45 + rng.randint(0, 30))
            ).isoformat()
            rows.append(
                (i, sku, name, cat_name, brand, price, cost, stock_qty, is_active, rating, country, updated_at)
            )

        cur.executemany(
            """
            INSERT INTO products (
                product_id, sku, name, category, brand, price_usd, cost_usd,
                stock_qty, is_active, rating, supplier_country, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            rows,
        )
        conn.commit()
    finally:
        conn.close()


def _seed_incoming_lake_files() -> None:
    """Export a 500-row sample CSV + Parquet feed into data/lake_incoming for file_lake testing."""
    LAKE_INCOMING_DIR.mkdir(parents=True, exist_ok=True)
    LAKE_OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    csv_path = LAKE_INCOMING_DIR / "products_feed.csv"
    pq_path = LAKE_INCOMING_DIR / "products_feed.parquet"
    if csv_path.exists() and pq_path.exists():
        return

    conn = sqlite3.connect(CATALOG_DB_PATH)
    conn.row_factory = sqlite3.Row
    try:
        rows = [dict(r) for r in conn.execute("SELECT * FROM products LIMIT 500").fetchall()]
        table = pa.Table.from_pylist(rows)
        pa_csv.write_csv(table, csv_path)
        pq.write_table(table, pq_path)
    finally:
        conn.close()


def _upsert_seed_connection(
    db: Session, name: str, connector_type: str, environment: str, config: dict
) -> ConnectionModel:
    existing = db.query(ConnectionModel).filter(ConnectionModel.name == name).first()
    if existing:
        return existing
    conn = ConnectionModel(
        name=name,
        connector_type=connector_type,
        environment=environment,
        config_json=json.dumps(config),
        encrypted_secrets="",
    )
    db.add(conn)
    db.commit()
    db.refresh(conn)
    return conn


def seed_demo_data() -> None:
    """Idempotently seed Product Catalog data, connections, and a starter pipeline."""
    _seed_product_catalog_sqlite()
    _seed_incoming_lake_files()

    db = SessionLocal()
    try:
        sqlite_src = _upsert_seed_connection(
            db,
            name="Product Catalog SQLite (Source)",
            connector_type="sqlite",
            environment="local",
            config={"database_path": str(CATALOG_DB_PATH)},
        )
        lake_tgt = _upsert_seed_connection(
            db,
            name="Local Parquet Data Lake (Target)",
            connector_type="file_lake",
            environment="local",
            config={"base_uri": str(LAKE_OUTPUT_DIR), "file_format": "parquet"},
        )
        _upsert_seed_connection(
            db,
            name="Incoming Catalog CSV/Parquet Feed",
            connector_type="file_lake",
            environment="local",
            config={"base_uri": str(LAKE_INCOMING_DIR), "file_format": "csv"},
        )
        port = os.getenv("PORT", "8000")
        _upsert_seed_connection(
            db,
            name="Product Catalog REST API",
            connector_type="rest_api",
            environment="local",
            config={
                "base_url": f"http://127.0.0.1:{port}",
                "default_endpoint": "/api/mock-catalog/products",
                "items_path": "items",
                "page_param": "page",
                "page_size_param": "page_size",
                "api_page_size": 200,
            },
        )

        starter_name = "Active Electronics Catalog -> Parquet Lake"
        existing_pipe = (
            db.query(PipelineModel).filter(PipelineModel.name == starter_name).first()
        )
        if not existing_pipe:
            mappings = [
                {"source_column": "product_id", "target_column": "product_id", "target_type": "int64", "selected": True},
                {"source_column": "sku", "target_column": "sku_code", "target_type": "string", "selected": True},
                {"source_column": "name", "target_column": "product_name", "target_type": "string", "selected": True},
                {"source_column": "category", "target_column": "category", "target_type": "string", "selected": True},
                {"source_column": "brand", "target_column": "brand", "target_type": "string", "selected": True},
                {"source_column": "price_usd", "target_column": "price_usd", "target_type": "float64", "selected": True},
                {"source_column": "stock_qty", "target_column": "stock_qty", "target_type": "int64", "selected": True},
                {"source_column": "is_active", "target_column": "is_active", "target_type": "bool", "selected": True},
                {"source_column": "rating", "target_column": "rating", "target_type": "float64", "selected": True},
                {"source_column": "updated_at", "target_column": "updated_at", "target_type": "timestamp", "selected": True},
            ]
            filters = [
                {"column": "category", "operator": "==", "value": "Electronics"},
                {"column": "is_active", "operator": "==", "value": 1},
                {"column": "price_usd", "operator": ">=", "value": 25.0},
            ]
            volume_controls = {
                "batch_size": 250,
                "max_rows_limit": None,
                "rate_limit_rows_per_sec": None,
                "incremental_column": "updated_at",
                "partition_by": ["category"],
            }
            db.add(
                PipelineModel(
                    name=starter_name,
                    description="Sample pipeline migrating active Electronics products >= $25 into partitioned Parquet with incremental watermarking.",
                    environment="local",
                    source_connection_id=sqlite_src.id,
                    source_entity="products",
                    target_connection_id=lake_tgt.id,
                    target_entity="curated_products",
                    write_mode="overwrite",
                    primary_keys_json=json.dumps(["product_id"]),
                    column_mappings_json=json.dumps(mappings),
                    filters_json=json.dumps(filters),
                    volume_controls_json=json.dumps(volume_controls),
                )
            )
            db.commit()
    finally:
        db.close()
