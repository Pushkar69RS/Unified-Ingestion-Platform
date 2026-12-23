"""Cloud-agnostic CSV / JSON / Parquet data lake connector via fsspec."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Iterator, Literal
from uuid import uuid4

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pa_csv
import pyarrow.parquet as pq

from app.cloud.providers import CloudProviderAdapter
from app.connectors.base import (
    BaseSource,
    BaseTarget,
    ConnectorRegistry,
    arrow_type_to_canonical,
)
from app.schemas import ColumnMetadata, FilterRule


def _build_storage_options(
    config: dict[str, Any], secrets: dict[str, str], cloud_adapter: CloudProviderAdapter
) -> dict[str, Any]:
    """Assemble fsspec storage_options for Local, AWS S3, or Azure ADLS Gen2."""
    opts: dict[str, Any] = dict(config.get("storage_options") or {})
    if cloud_adapter.environment == "aws":
        if secrets.get("aws_access_key_id"):
            opts.setdefault("key", secrets["aws_access_key_id"])
        if secrets.get("aws_secret_access_key"):
            opts.setdefault("secret", secrets["aws_secret_access_key"])
        if secrets.get("aws_session_token"):
            opts.setdefault("token", secrets["aws_session_token"])
        if config.get("region"):
            opts.setdefault("client_kwargs", {"region_name": config["region"]})
    elif cloud_adapter.environment == "azure":
        if config.get("account_name"):
            opts.setdefault("account_name", config["account_name"])
        if secrets.get("account_key"):
            opts.setdefault("account_key", secrets["account_key"])
        if secrets.get("sas_token"):
            opts.setdefault("sas_token", secrets["sas_token"])
    return opts


def _infer_format(entity: str, default_format: str) -> str:
    lower = entity.lower()
    if lower.endswith(".parquet") or lower.endswith(".pq"):
        return "parquet"
    if lower.endswith(".csv"):
        return "csv"
    if lower.endswith(".json") or lower.endswith(".jsonl") or lower.endswith(".ndjson"):
        return "json"
    return default_format.lower()


def _sanitize_partition_value(val: Any) -> str:
    if val is None:
        return "__HIVE_DEFAULT_PARTITION__"
    text = str(val).strip()
    return text.replace("/", "_").replace("\\", "_").replace("=", "_") or "_empty_"


class _FileLakeMixin:
    def _get_fs_and_base(self):
        storage_options = _build_storage_options(self.config, self.secrets, self.cloud_adapter)
        fs = self.cloud_adapter.get_filesystem(storage_options)
        base_uri = str(self.config.get("base_uri", "./data/lake"))
        resolved_base = self.cloud_adapter.normalize_uri(base_uri)
        return fs, resolved_base

    def _resolve_entity_files(self, fs, entity_uri: str, fmt: str) -> list[str]:
        if fs.isfile(entity_uri):
            return [entity_uri]
        if fs.isdir(entity_uri):
            ext_map = {
                "parquet": (".parquet", ".pq"),
                "csv": (".csv",),
                "json": (".json", ".jsonl", ".ndjson"),
            }
            valid_exts = ext_map.get(fmt, (".parquet", ".csv", ".json", ".jsonl"))
            files = [
                f
                for f in fs.find(entity_uri)
                if f.lower().endswith(valid_exts) and not Path(f).name.startswith("_")
            ]
            return sorted(files)
        return []


@ConnectorRegistry.register_source("file_lake")
class FileLakeSource(BaseSource, _FileLakeMixin):
    """Streaming CSV / JSON / Parquet reader backed by fsspec (Local, S3, ADLS)."""

    supports_predicate_pushdown = False

    def test_connection(self) -> bool:
        try:
            fs, base_uri = self._get_fs_and_base()
            if self.cloud_adapter.environment == "local":
                fs.makedirs(base_uri, exist_ok=True)
            else:
                if not fs.exists(base_uri):
                    self.last_error = f"URI does not exist: {base_uri}"
                    return False
            self.last_error = None
            return True
        except Exception as exc:
            self.last_error = str(exc)
            return False

    def discover_entities(self) -> list[str]:
        fs, base_uri = self._get_fs_and_base()
        if not fs.exists(base_uri):
            return []
        entities: set[str] = set()
        for entry in fs.ls(base_uri, detail=True):
            name = entry["name"] if isinstance(entry, dict) else str(entry)
            rel = Path(name).name
            if rel.startswith(".") or rel.startswith("_"):
                continue
            entities.add(rel)
        return sorted(entities)

    def discover_schema(self, entity: str) -> list[ColumnMetadata]:
        fs, base_uri = self._get_fs_and_base()
        default_fmt = str(self.config.get("file_format", "parquet"))
        fmt = _infer_format(entity, default_fmt)
        entity_uri = self.cloud_adapter.normalize_uri(base_uri, entity)
        files = self._resolve_entity_files(fs, entity_uri, fmt)
        if not files:
            return []

        first_file = files[0]
        sample_table: pa.Table | None = None
        if fmt == "parquet":
            with fs.open(first_file, "rb") as f:
                pf = pq.ParquetFile(f)
                for batch in pf.iter_batches(batch_size=5):
                    sample_table = pa.Table.from_batches([batch])
                    break
                if sample_table is None:
                    sample_table = pf.schema_arrow.empty_table()
        elif fmt == "csv":
            with fs.open(first_file, "rb") as f:
                reader = pa_csv.open_csv(f, read_options=pa_csv.ReadOptions(block_size=1 << 18))
                for batch in reader:
                    sample_table = pa.Table.from_batches([batch]).slice(0, 5)
                    break
        else:
            for batch in self._stream_json_file(fs, first_file, batch_size=5):
                sample_table = batch
                break

        if sample_table is None:
            return []

        rows = sample_table.to_pylist()
        result: list[ColumnMetadata] = []
        for field in sample_table.schema:
            samples = [r.get(field.name) for r in rows if r.get(field.name) is not None][:3]
            result.append(
                ColumnMetadata(
                    name=field.name,
                    native_type=str(field.type),
                    canonical_type=arrow_type_to_canonical(field.type),
                    nullable=field.nullable,
                    sample_values=samples,
                )
            )
        return result

    def _stream_json_file(self, fs, path: str, batch_size: int) -> Iterator[pa.Table]:
        with fs.open(path, "r", encoding="utf-8") as f:
            first_char = ""
            pos = f.tell()
            while True:
                ch = f.read(1)
                if not ch:
                    return
                if not ch.isspace():
                    first_char = ch
                    break
            f.seek(pos)

            if first_char == "[":
                data = json.load(f)
                if isinstance(data, list):
                    for i in range(0, len(data), batch_size):
                        chunk = data[i : i + batch_size]
                        if chunk:
                            yield pa.Table.from_pylist(chunk)
                return

            buf: list[dict[str, Any]] = []
            for line in f:
                stripped = line.strip()
                if not stripped:
                    continue
                buf.append(json.loads(stripped))
                if len(buf) >= batch_size:
                    yield pa.Table.from_pylist(buf)
                    buf.clear()
            if buf:
                yield pa.Table.from_pylist(buf)

    def stream_batches(
        self,
        entity: str,
        columns: list[str] | None = None,
        filters: list[FilterRule] | None = None,
        batch_size: int = 1000,
        watermark_col: str | None = None,
        watermark_val: Any | None = None,
    ) -> Iterator[pa.Table]:
        fs, base_uri = self._get_fs_and_base()
        default_fmt = str(self.config.get("file_format", "parquet"))
        fmt = _infer_format(entity, default_fmt)
        entity_uri = self.cloud_adapter.normalize_uri(base_uri, entity)
        files = self._resolve_entity_files(fs, entity_uri, fmt)

        for file_path in files:
            if fmt == "parquet":
                with fs.open(file_path, "rb") as f:
                    pf = pq.ParquetFile(f)
                    avail = set(pf.schema_arrow.names)
                    read_cols = [c for c in columns if c in avail] if columns else None
                    for batch in pf.iter_batches(batch_size=batch_size, columns=read_cols):
                        yield pa.Table.from_batches([batch])
            elif fmt == "csv":
                with fs.open(file_path, "rb") as f:
                    reader = pa_csv.open_csv(
                        f, read_options=pa_csv.ReadOptions(block_size=1 << 20)
                    )
                    acc: list[pa.RecordBatch] = []
                    acc_rows = 0
                    for batch in reader:
                        acc.append(batch)
                        acc_rows += batch.num_rows
                        if acc_rows >= batch_size:
                            combined = pa.Table.from_batches(acc)
                            offset = 0
                            while offset < combined.num_rows:
                                slice_tbl = combined.slice(offset, batch_size)
                                if slice_tbl.num_rows == batch_size:
                                    yield slice_tbl
                                    offset += batch_size
                                else:
                                    acc = slice_tbl.to_batches()
                                    acc_rows = slice_tbl.num_rows
                                    break
                            else:
                                acc = []
                                acc_rows = 0
                    if acc_rows > 0:
                        yield pa.Table.from_batches(acc)
            else:
                yield from self._stream_json_file(fs, file_path, batch_size=batch_size)


@ConnectorRegistry.register_target("file_lake")
class FileLakeTarget(BaseTarget, _FileLakeMixin):
    """Partition-aware CSV / JSON / Parquet writer backed by fsspec."""

    def __init__(
        self,
        config: dict[str, Any],
        secrets: dict[str, str],
        cloud_adapter: CloudProviderAdapter,
    ) -> None:
        super().__init__(config, secrets, cloud_adapter)
        self._initialized_entities: set[str] = set()
        self._batch_counter = 0

    def test_connection(self) -> bool:
        try:
            fs, base_uri = self._get_fs_and_base()
            if self.cloud_adapter.environment == "local":
                fs.makedirs(base_uri, exist_ok=True)
            else:
                if not fs.exists(base_uri):
                    self.last_error = f"Target URI does not exist: {base_uri}"
                    return False
            self.last_error = None
            return True
        except Exception as exc:
            self.last_error = str(exc)
            return False

    def _write_single_file(self, fs, target_path: str, table: pa.Table, fmt: str) -> None:
        parent = str(Path(target_path).parent) if self.cloud_adapter.environment == "local" else target_path.rsplit("/", 1)[0]
        fs.makedirs(parent, exist_ok=True)

        if fmt == "parquet":
            with fs.open(target_path, "wb") as f:
                pq.write_table(table, f, compression="snappy")
        elif fmt == "csv":
            with fs.open(target_path, "wb") as f:
                pa_csv.write_csv(table, f)
        else:
            rows = table.to_pylist()
            with fs.open(target_path, "w", encoding="utf-8") as f:
                for row in rows:
                    f.write(json.dumps(row, default=str) + "\n")

    def _upsert_into_existing(
        self, fs, entity_uri: str, fmt: str, incoming: pa.Table, primary_keys: list[str]
    ) -> None:
        """Merge incoming rows by primary_keys against existing files in entity_uri."""
        existing_files = self._resolve_entity_files(fs, entity_uri, fmt)
        key_set = set()
        incoming_rows = incoming.to_pylist()
        for r in incoming_rows:
            key_set.add(tuple(r.get(pk) for pk in primary_keys))

        # Rewrite existing files excluding updated keys (bounded per existing file)
        for existing_file in existing_files:
            if fmt == "parquet":
                with fs.open(existing_file, "rb") as f:
                    tbl = pq.read_table(f)
            elif fmt == "csv":
                with fs.open(existing_file, "rb") as f:
                    tbl = pa_csv.read_csv(f)
            else:
                with fs.open(existing_file, "r", encoding="utf-8") as f:
                    tbl = pa.Table.from_pylist([json.loads(ln) for ln in f if ln.strip()])

            kept_rows = [
                row
                for row in tbl.to_pylist()
                if tuple(row.get(pk) for pk in primary_keys) not in key_set
            ]
            if len(kept_rows) == tbl.num_rows:
                continue
            if kept_rows:
                self._write_single_file(
                    fs, existing_file, pa.Table.from_pylist(kept_rows, schema=tbl.schema), fmt
                )
            else:
                fs.rm(existing_file)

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

        fs, base_uri = self._get_fs_and_base()
        default_fmt = str(self.config.get("file_format", "parquet"))
        fmt = _infer_format(entity, default_fmt)
        ext = "jsonl" if fmt == "json" else fmt
        entity_uri = self.cloud_adapter.normalize_uri(base_uri, entity)

        if mode == "overwrite" and entity not in self._initialized_entities:
            if fs.exists(entity_uri):
                fs.rm(entity_uri, recursive=True)

        self._initialized_entities.add(entity)
        fs.makedirs(entity_uri, exist_ok=True)

        if mode == "upsert" and primary_keys:
            valid_pks = [pk for pk in primary_keys if pk in table.column_names]
            if valid_pks:
                self._upsert_into_existing(fs, entity_uri, fmt, table, valid_pks)

        self._batch_counter += 1
        valid_partitions = [col for col in partition_by if col in table.column_names]

        if not valid_partitions:
            filename = f"part-{self._batch_counter:05d}-{uuid4().hex[:8]}.{ext}"
            target_path = self.cloud_adapter.normalize_uri(entity_uri, filename)
            self._write_single_file(fs, target_path, table, fmt)
            return table.num_rows

        # Partitioned Hive-style output: col=val/part-xxxxx.ext
        rows = table.to_pylist()
        buckets: dict[tuple[tuple[str, str], ...], list[int]] = {}
        for idx, row in enumerate(rows):
            part_key = tuple(
                (col, _sanitize_partition_value(row.get(col))) for col in valid_partitions
            )
            buckets.setdefault(part_key, []).append(idx)

        total_written = 0
        for part_key, indices in buckets.items():
            sub_table = table.take(indices)
            part_segments = [f"{col}={val}" for col, val in part_key]
            filename = f"part-{self._batch_counter:05d}-{uuid4().hex[:8]}.{ext}"
            target_path = self.cloud_adapter.normalize_uri(entity_uri, *part_segments, filename)
            self._write_single_file(fs, target_path, sub_table, fmt)
            total_written += sub_table.num_rows

        return total_written

    def finalize(self) -> None:
        return None
