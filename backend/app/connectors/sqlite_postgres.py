"""Relational SQLite & PostgreSQL source/target connector with predicate pushdown & upsert."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterator, Literal
from urllib.parse import quote_plus

import pyarrow as pa
from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    Float,
    Integer,
    MetaData,
    Numeric,
    Table,
    Text,
    create_engine,
    inspect,
    text,
)
from sqlalchemy.engine import Engine

from app.cloud.providers import CloudProviderAdapter
from app.connectors.base import (
    BaseSource,
    BaseTarget,
    ConnectorRegistry,
    arrow_type_to_canonical,
    sql_type_to_canonical,
)
from app.schemas import ColumnMetadata, FilterRule


def _resolve_sqlalchemy_url(
    dialect: str, config: dict[str, Any], secrets: dict[str, str], cloud_adapter: CloudProviderAdapter
) -> str:
    """Build a SQLAlchemy connection URL from config + decrypted/cloud secrets."""
    if config.get("dsn"):
        return str(config["dsn"])
    if secrets.get("dsn"):
        return secrets["dsn"]
    if secrets.get("secret_ref"):
        resolved = cloud_adapter.get_secret(secrets["secret_ref"])
        if resolved:
            return resolved

    if dialect == "sqlite":
        db_path = config.get("database_path", "./data/catalog.db")
        resolved_path = cloud_adapter.normalize_uri(str(db_path))
        Path(resolved_path).parent.mkdir(parents=True, exist_ok=True)
        return f"sqlite:///{Path(resolved_path).as_posix()}"

    # PostgreSQL URL assembly
    host = config.get("host", "localhost")
    port = int(config.get("port", 5432))
    database = config.get("database", "postgres")
    username = config.get("username", "postgres")
    password = secrets.get("password", "")
    if not password and config.get("password_secret_ref"):
        password = cloud_adapter.get_secret(str(config["password_secret_ref"])) or ""
    user_enc = quote_plus(str(username))
    pass_enc = quote_plus(str(password))
    return f"postgresql+psycopg2://{user_enc}:{pass_enc}@{host}:{port}/{database}"


def _sa_type_from_arrow(arrow_type: pa.DataType):
    """Map PyArrow type to SQLAlchemy column type for DDL creation."""
    if pa.types.is_boolean(arrow_type):
        return Boolean()
    if pa.types.is_integer(arrow_type):
        return Integer()
    if pa.types.is_floating(arrow_type):
        return Float()
    if pa.types.is_decimal(arrow_type):
        return Numeric(18, 4)
    if pa.types.is_timestamp(arrow_type) or pa.types.is_date(arrow_type):
        return DateTime(timezone=True)
    return Text()


def _serialize_cell_for_sql(val: Any) -> Any:
    """Convert Arrow/Python scalar to SQL-friendly Python primitive."""
    if isinstance(val, Decimal):
        return float(val)
    if isinstance(val, datetime) and val.tzinfo is None:
        return val.replace(tzinfo=timezone.utc)
    return val


def _rows_to_arrow_table(rows: list[dict[str, Any]], col_names: list[str]) -> pa.Table:
    """Convert fetched SQL rows into a PyArrow Table safely."""
    if not rows:
        arrays = [pa.array([], type=pa.string()) for _ in col_names]
        return pa.table(dict(zip(col_names, arrays)))

    columns_data: dict[str, list[Any]] = {c: [] for c in col_names}
    for row in rows:
        for c in col_names:
            val = row.get(c)
            if isinstance(val, Decimal):
                val = float(val)
            columns_data[c].append(val)

    arrays: dict[str, pa.Array] = {}
    for c, vals in columns_data.items():
        try:
            arrays[c] = pa.array(vals)
        except (pa.ArrowInvalid, pa.ArrowTypeError):
            arrays[c] = pa.array([None if v is None else str(v) for v in vals], type=pa.string())
    return pa.table(arrays)


class _RelationalBase:
    """Shared engine & SQL predicate pushdown compiler for SQLite and PostgreSQL."""

    dialect_name: str = "sqlite"

    def _create_engine(
        self,
        config: dict[str, Any],
        secrets: dict[str, str],
        cloud_adapter: CloudProviderAdapter,
    ) -> Engine:
        url = _resolve_sqlalchemy_url(self.dialect_name, config, secrets, cloud_adapter)
        connect_args = {"check_same_thread": False} if url.startswith("sqlite") else {}
        return create_engine(url, connect_args=connect_args, future=True)

    @staticmethod
    def _quote_ident(engine: Engine, ident: str) -> str:
        return engine.dialect.identifier_preparer.quote(ident)

    def _compile_where_clause(
        self,
        engine: Engine,
        filters: list[FilterRule] | None,
        watermark_col: str | None,
        watermark_val: Any | None,
    ) -> tuple[str, dict[str, Any]]:
        """Compile FilterRule list and watermark predicate into parameterized SQL WHERE."""
        clauses: list[str] = []
        params: dict[str, Any] = {}
        idx = 0

        for rule in filters or []:
            if rule.value == "" and rule.operator in ("==", "!=", ">", ">=", "<", "<="):
                continue
            col_q = self._quote_ident(engine, rule.column)
            op = rule.operator
            param_name = f"p_{idx}"
            idx += 1

            if op == "==":
                if rule.value is None:
                    clauses.append(f"{col_q} IS NULL")
                else:
                    clauses.append(f"{col_q} = :{param_name}")
                    params[param_name] = rule.value
            elif op == "!=":
                if rule.value is None:
                    clauses.append(f"{col_q} IS NOT NULL")
                else:
                    clauses.append(f"{col_q} != :{param_name}")
                    params[param_name] = rule.value
            elif op in (">", ">=", "<", "<="):
                clauses.append(f"{col_q} {op} :{param_name}")
                params[param_name] = rule.value
            elif op == "contains":
                clauses.append(f"CAST({col_q} AS TEXT) LIKE :{param_name}")
                params[param_name] = f"%{rule.value}%"
            elif op in ("in", "not_in"):
                values = rule.value if isinstance(rule.value, list) else [
                    v.strip() for v in str(rule.value).split(",") if v.strip()
                ]
                if not values:
                    clauses.append("1 = 0" if op == "in" else "1 = 1")
                else:
                    placeholders: list[str] = []
                    for j, item in enumerate(values):
                        p_key = f"{param_name}_{j}"
                        placeholders.append(f":{p_key}")
                        params[p_key] = item
                    sql_op = "IN" if op == "in" else "NOT IN"
                    clauses.append(f"{col_q} {sql_op} ({', '.join(placeholders)})")

        if watermark_col and watermark_val is not None:
            wm_q = self._quote_ident(engine, watermark_col)
            clauses.append(f"{wm_q} > :wm_val")
            params["wm_val"] = watermark_val

        if not clauses:
            return "", params
        return " WHERE " + " AND ".join(clauses), params


class RelationalSource(BaseSource, _RelationalBase):
    """Streaming SQL source with SQL predicate pushdown."""

    supports_predicate_pushdown = True

    def test_connection(self) -> bool:
        try:
            engine = self._create_engine(self.config, self.secrets, self.cloud_adapter)
            with engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            engine.dispose()
            self.last_error = None
            return True
        except Exception as exc:
            self.last_error = str(exc)
            return False

    def discover_entities(self) -> list[str]:
        engine = self._create_engine(self.config, self.secrets, self.cloud_adapter)
        try:
            insp = inspect(engine)
            tables = sorted(insp.get_table_names() + insp.get_view_names())
            return tables
        finally:
            engine.dispose()

    def discover_schema(self, entity: str) -> list[ColumnMetadata]:
        engine = self._create_engine(self.config, self.secrets, self.cloud_adapter)
        try:
            insp = inspect(engine)
            cols = insp.get_columns(entity)
            q_entity = self._quote_ident(engine, entity)

            sample_rows: list[dict[str, Any]] = []
            with engine.connect() as conn:
                res = conn.execute(text(f"SELECT * FROM {q_entity} LIMIT 5"))
                sample_rows = [dict(r._mapping) for r in res]

            metadata: list[ColumnMetadata] = []
            for col in cols:
                name = str(col["name"])
                native_type = str(col["type"])
                canonical = sql_type_to_canonical(native_type)
                samples = [row.get(name) for row in sample_rows if row.get(name) is not None][:3]
                metadata.append(
                    ColumnMetadata(
                        name=name,
                        native_type=native_type,
                        canonical_type=canonical,
                        nullable=bool(col.get("nullable", True)),
                        sample_values=samples,
                    )
                )
            return metadata
        finally:
            engine.dispose()

    def estimate_row_count(
        self,
        entity: str,
        filters: list[FilterRule] | None = None,
        watermark_col: str | None = None,
        watermark_val: Any | None = None,
    ) -> int | None:
        engine = self._create_engine(self.config, self.secrets, self.cloud_adapter)
        try:
            q_entity = self._quote_ident(engine, entity)
            where_sql, params = self._compile_where_clause(
                engine, filters, watermark_col, watermark_val
            )
            with engine.connect() as conn:
                cnt = conn.execute(
                    text(f"SELECT COUNT(*) FROM {q_entity}{where_sql}"), params
                ).scalar()
                return int(cnt or 0)
        except Exception:
            return None
        finally:
            engine.dispose()

    def stream_batches(
        self,
        entity: str,
        columns: list[str] | None = None,
        filters: list[FilterRule] | None = None,
        batch_size: int = 1000,
        watermark_col: str | None = None,
        watermark_val: Any | None = None,
    ) -> Iterator[pa.Table]:
        engine = self._create_engine(self.config, self.secrets, self.cloud_adapter)
        try:
            insp = inspect(engine)
            available_cols = [str(c["name"]) for c in insp.get_columns(entity)]
            selected_cols = [c for c in (columns or available_cols) if c in available_cols]
            if not selected_cols:
                selected_cols = available_cols

            col_sql = ", ".join(self._quote_ident(engine, c) for c in selected_cols)
            q_entity = self._quote_ident(engine, entity)
            where_sql, params = self._compile_where_clause(
                engine, filters, watermark_col, watermark_val
            )
            order_sql = (
                f" ORDER BY {self._quote_ident(engine, watermark_col)} ASC"
                if watermark_col and watermark_col in available_cols
                else ""
            )
            sql_str = f"SELECT {col_sql} FROM {q_entity}{where_sql}{order_sql}"
            self.last_pushdown_sql = sql_str

            with engine.connect() as conn:
                stream_conn = conn.execution_options(stream_results=True)
                result = stream_conn.execute(text(sql_str), params)
                while True:
                    fetched = result.fetchmany(batch_size)
                    if not fetched:
                        break
                    rows = [dict(r._mapping) for r in fetched]
                    yield _rows_to_arrow_table(rows, selected_cols)
        finally:
            engine.dispose()


class RelationalTarget(BaseTarget, _RelationalBase):
    """Relational SQL target supporting append, overwrite, and primary-key upsert."""

    def __init__(
        self,
        config: dict[str, Any],
        secrets: dict[str, str],
        cloud_adapter: CloudProviderAdapter,
    ) -> None:
        super().__init__(config, secrets, cloud_adapter)
        self._engine: Engine | None = None
        self._initialized_entities: set[str] = set()

    def _get_engine(self) -> Engine:
        if self._engine is None:
            self._engine = self._create_engine(self.config, self.secrets, self.cloud_adapter)
        return self._engine

    def test_connection(self) -> bool:
        try:
            engine = self._get_engine()
            with engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            self.last_error = None
            return True
        except Exception as exc:
            self.last_error = str(exc)
            return False

    def _ensure_table(
        self,
        engine: Engine,
        entity: str,
        table: pa.Table,
        mode: Literal["append", "overwrite", "upsert"],
        primary_keys: list[str],
    ) -> Table:
        insp = inspect(engine)
        exists = insp.has_table(entity)

        if mode == "overwrite" and entity not in self._initialized_entities and exists:
            with engine.begin() as conn:
                conn.execute(text(f"DROP TABLE IF EXISTS {self._quote_ident(engine, entity)}"))
            exists = False

        metadata = MetaData()
        if exists:
            sa_table = Table(entity, metadata, autoload_with=engine)
        else:
            pk_set = set(primary_keys)
            cols = [
                Column(
                    field.name,
                    _sa_type_from_arrow(field.type),
                    primary_key=(field.name in pk_set),
                    nullable=(field.name not in pk_set),
                )
                for field in table.schema
            ]
            sa_table = Table(entity, metadata, *cols)
            metadata.create_all(engine)

        self._initialized_entities.add(entity)
        return sa_table

    def write_chunk(
        self,
        entity: str,
        table: pa.Table,
        mode: Literal["append", "overwrite", "upsert"],
        primary_keys: list[str],
        partition_by: list[str],
    ) -> int:
        if table.num_rows == 0:
            return 0

        engine = self._get_engine()
        sa_table = self._ensure_table(engine, entity, table, mode, primary_keys)

        raw_rows = table.to_pylist()
        rows = [
            {k: _serialize_cell_for_sql(v) for k, v in row.items()}
            for row in raw_rows
        ]

        with engine.begin() as conn:
            if mode == "upsert" and primary_keys:
                valid_pks = [pk for pk in primary_keys if pk in table.column_names]
                if valid_pks:
                    if engine.dialect.name == "sqlite":
                        from sqlalchemy.dialects.sqlite import insert as sqlite_insert

                        stmt = sqlite_insert(sa_table).values(rows)
                        update_cols = {
                            c.name: getattr(stmt.excluded, c.name)
                            for c in sa_table.columns
                            if c.name not in valid_pks
                        }
                        if update_cols:
                            stmt = stmt.on_conflict_do_update(
                                index_elements=valid_pks, set_=update_cols
                            )
                        else:
                            stmt = stmt.on_conflict_do_nothing(index_elements=valid_pks)
                        conn.execute(stmt)
                    elif engine.dialect.name == "postgresql":
                        from sqlalchemy.dialects.postgresql import insert as pg_insert

                        stmt = pg_insert(sa_table).values(rows)
                        update_cols = {
                            c.name: getattr(stmt.excluded, c.name)
                            for c in sa_table.columns
                            if c.name not in valid_pks
                        }
                        if update_cols:
                            stmt = stmt.on_conflict_do_update(
                                index_elements=valid_pks, set_=update_cols
                            )
                        else:
                            stmt = stmt.on_conflict_do_nothing(index_elements=valid_pks)
                        conn.execute(stmt)
                    else:
                        conn.execute(sa_table.insert(), rows)
                else:
                    conn.execute(sa_table.insert(), rows)
            else:
                conn.execute(sa_table.insert(), rows)

        return len(rows)

    def finalize(self) -> None:
        if self._engine is not None:
            self._engine.dispose()
            self._engine = None


@ConnectorRegistry.register_source("sqlite")
class SQLiteSource(RelationalSource):
    dialect_name = "sqlite"


@ConnectorRegistry.register_target("sqlite")
class SQLiteTarget(RelationalTarget):
    dialect_name = "sqlite"


@ConnectorRegistry.register_source("postgres")
class PostgresSource(RelationalSource):
    dialect_name = "postgresql"


@ConnectorRegistry.register_target("postgres")
class PostgresTarget(RelationalTarget):
    dialect_name = "postgresql"
