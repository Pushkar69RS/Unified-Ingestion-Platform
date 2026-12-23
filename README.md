# Unified Data Ingestion Platform

A production-grade, cloud-agnostic **Unified Data Ingestion Web Application** built with **FastAPI (Python 3.11+)** + **PyArrow Streaming Engine** on the backend and **React + TypeScript + Tailwind CSS (Vite)** on the frontend.

---

## Architecture Overview

### 1. Decoupled Control Plane vs. Data Plane
- **Control Plane (`backend/app/database.py`, `routers/`)**: FastAPI + SQLAlchemy (SQLite by default, PostgreSQL-compatible) stores connection profiles (with Fernet-encrypted secrets), pipeline specifications, execution telemetry, and incremental watermarks.
- **Data Plane (`backend/app/engine/`)**: Bounded streaming execution powered by **PyArrow (`pyarrow.Table`, `pyarrow.compute`)**. Datasets are never loaded whole into memory; rows stream in bounded `batch_size` chunks through vectorized C++ column pruning, filtering, default injection, and type casting.

### 2. Pluggable Connector Registry (`backend/app/connectors/`)
All connectors register via `@ConnectorRegistry.register_source("type")` or `@ConnectorRegistry.register_target("type")`:
- `sqlite` / `postgres` (`sqlite_postgres.py`): SQLAlchemy streaming (`stream_results=True`, `fetchmany(batch_size)`), parameterized **SQL predicate pushdown** (`WHERE` clause compilation), and dialect-aware **primary-key upsert** (`ON CONFLICT DO UPDATE`).
- `file_lake` (`file_lake.py`): `fsspec`-backed Parquet, CSV, and JSON Lines reader/writer supporting Hive-style partitioning (`category=Electronics/part-00001.parquet`) and key-based upsert across Local, S3, and ADLS Gen2.
- `rest_api` (`rest_api.py`): Paginated HTTP JSON source (`httpx`) with configurable dot-path extraction (`items`), bearer/API-key auth, and a built-in demo endpoint (`/api/mock-catalog/products`).

### 3. Cloud-Agnostic Adapter (`backend/app/cloud/providers.py`)
`CloudProviderAdapter` decouples pipelines from cloud vendor SDKs:
| Environment | Filesystem (`fsspec`) | Secrets Resolution |
| :--- | :--- | :--- |
| `local` | `file://` local disk | `.env` + Fernet-encrypted SQLite |
| `aws` | `s3://` (`s3fs`) | AWS Secrets Manager (`boto3`) |
| `azure` | `abfs://` (`adlfs`) | Azure Key Vault (`azure-keyvault-secrets`) |

### 4. Product Catalog Demo (Pre-Seeded on Startup)
On startup (`backend/app/seed.py`), the platform automatically seeds:
- **`data/product_catalog_source.db`**: 2,500 realistic Product Catalog rows (`products` + `categories`).
- **`data/lake_incoming/`**: 500-row sample CSV & Parquet feeds.
- **4 Connections**: SQLite Source, Local Parquet Target, Incoming CSV/Parquet Feed, and Product Catalog REST API.
- **1 Starter Pipeline**: `Active Electronics Catalog -> Parquet Lake` (filtered, renamed, cast, partitioned by `category`, with `updated_at` incremental watermarking).

---

## Local Quick Start

### 1. Backend (FastAPI + PyArrow)
```powershell
cd backend
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
uvicorn app.main:app --reload --port 8000
```

### 2. Frontend (React + Vite + Tailwind)
```powershell
cd frontend
npm install
npm run dev
```
Open `http://localhost:5173`. Vite proxies `/api/*` requests to `http://127.0.0.1:8000`.

### 3. One-Command Docker Startup
```bash
docker compose up --build
```

---

## Migrating to AWS or Azure

Pipeline specifications remain **100% unchanged** when promoting from `local` to `aws` or `azure`:

1. **Install optional cloud drivers** in `backend/requirements.txt`:
   - **AWS**: `pip install s3fs boto3` (and `psycopg2-binary` for RDS/Aurora PostgreSQL).
   - **Azure**: `pip install adlfs azure-keyvault-secrets azure-identity` (and `psycopg2-binary` for Azure PostgreSQL).
2. **Update Connection Profiles**:
   - **AWS**: Set `environment: "aws"`, `base_uri: "s3://your-bucket/curated"`, and attach IAM Role credentials or Secrets Manager references.
   - **Azure**: Set `environment: "azure"`, `base_uri: "abfs://container@account.dfs.core.windows.net/curated"`, `AZURE_KEY_VAULT_URL`, and Managed Identity / SAS credentials.
3. **Control Plane Database**: Set `CONTROL_PLANE_DB_URL=postgresql+psycopg2://...` to move the Control Plane metadata store from SQLite to managed RDS/Azure PostgreSQL.
