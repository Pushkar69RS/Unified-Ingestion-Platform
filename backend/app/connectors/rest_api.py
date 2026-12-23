"""Paginated REST API source connector."""

from __future__ import annotations

from typing import Any, Iterator

import httpx
import pyarrow as pa

from app.connectors.base import BaseSource, ConnectorRegistry, arrow_type_to_canonical
from app.schemas import ColumnMetadata, FilterRule


def _extract_by_dot_path(payload: Any, dot_path: str | None) -> Any:
    if not dot_path:
        return payload
    cur = payload
    for key in dot_path.split("."):
        if isinstance(cur, dict) and key in cur:
            cur = cur[key]
        else:
            return []
    return cur


@ConnectorRegistry.register_source("rest_api")
class RestApiSource(BaseSource):
    """Paginated HTTP JSON API source yielding bounded PyArrow Tables."""

    supports_predicate_pushdown = False

    def _build_headers(self) -> dict[str, str]:
        headers: dict[str, str] = {"Accept": "application/json"}
        token = self.secrets.get("bearer_token") or self.secrets.get("api_key")
        if not token and self.config.get("secret_ref"):
            token = self.cloud_adapter.get_secret(str(self.config["secret_ref"]))
        if token:
            auth_header = str(self.config.get("auth_header", "Authorization"))
            prefix = str(self.config.get("auth_prefix", "Bearer "))
            headers[auth_header] = f"{prefix}{token}" if auth_header == "Authorization" else token
        return headers

    def _base_url(self) -> str:
        return str(self.config.get("base_url", "http://127.0.0.1:8000")).rstrip("/")

    def test_connection(self) -> bool:
        try:
            health_ep = str(self.config.get("health_endpoint") or self.discover_entities()[0])
            url = f"{self._base_url()}/{health_ep.lstrip('/')}"
            with httpx.Client(timeout=5.0, headers=self._build_headers()) as client:
                resp = client.get(url, params={"page": 1, "page_size": 1})
                resp.raise_for_status()
            self.last_error = None
            return True
        except Exception as exc:
            self.last_error = str(exc)
            return False

    def discover_entities(self) -> list[str]:
        configured = self.config.get("endpoints")
        if isinstance(configured, list) and configured:
            return [str(ep) for ep in configured]
        default_ep = self.config.get("default_endpoint", "/api/mock-catalog/products")
        return [str(default_ep)]

    def discover_schema(self, entity: str) -> list[ColumnMetadata]:
        first_batch: pa.Table | None = None
        for tbl in self.stream_batches(entity, batch_size=5):
            first_batch = tbl
            break
        if first_batch is None:
            return []

        rows = first_batch.to_pylist()
        cols: list[ColumnMetadata] = []
        for field in first_batch.schema:
            samples = [r.get(field.name) for r in rows if r.get(field.name) is not None][:3]
            cols.append(
                ColumnMetadata(
                    name=field.name,
                    native_type=str(field.type),
                    canonical_type=arrow_type_to_canonical(field.type),
                    nullable=field.nullable,
                    sample_values=samples,
                )
            )
        return cols

    def stream_batches(
        self,
        entity: str,
        columns: list[str] | None = None,
        filters: list[FilterRule] | None = None,
        batch_size: int = 1000,
        watermark_col: str | None = None,
        watermark_val: Any | None = None,
    ) -> Iterator[pa.Table]:
        url = f"{self._base_url()}/{entity.lstrip('/')}"
        page_param = str(self.config.get("page_param", "page"))
        size_param = str(self.config.get("page_size_param", "page_size"))
        items_path = str(self.config.get("items_path", "items"))
        page_size = min(int(self.config.get("api_page_size", batch_size)), batch_size)
        max_pages = int(self.config.get("max_pages", 1000))

        headers = self._build_headers()
        page = 1
        with httpx.Client(timeout=15.0, headers=headers) as client:
            while page <= max_pages:
                params: dict[str, Any] = {page_param: page, size_param: page_size}
                if watermark_col and watermark_val is not None:
                    params["updated_after"] = watermark_val
                resp = client.get(url, params=params)
                resp.raise_for_status()
                payload = resp.json()

                items = (
                    payload
                    if isinstance(payload, list)
                    else _extract_by_dot_path(payload, items_path)
                )
                if not items:
                    break

                table = pa.Table.from_pylist(items)
                if columns:
                    keep = [c for c in columns if c in table.column_names]
                    if keep:
                        table = table.select(keep)
                yield table

                if len(items) < page_size:
                    break
                page += 1
