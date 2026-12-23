"""Vectorized PyArrow filtering, projection, type casting, and default injection."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

from app.connectors.base import canonical_to_arrow
from app.schemas import CanonicalType, ColumnMapping, FilterRule


def _parse_bool(val: Any) -> bool:
    if isinstance(val, bool):
        return val
    s = str(val).strip().lower()
    if s in ("1", "true", "t", "yes", "y"):
        return True
    if s in ("0", "false", "f", "no", "n"):
        return False
    raise ValueError(f"Cannot parse boolean from {val!r}")


def _parse_timestamp(val: Any) -> datetime:
    if isinstance(val, datetime):
        return val if val.tzinfo else val.replace(tzinfo=timezone.utc)
    text = str(val).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _coerce_value_for_arrow_type(val: Any, target_type: pa.DataType) -> Any:
    """Coerce a Python/JSON filter or default scalar to match an Arrow DataType."""
    if val is None:
        return None
    if pa.types.is_boolean(target_type):
        return _parse_bool(val)
    if pa.types.is_integer(target_type):
        return int(float(val)) if isinstance(val, str) and "." in val else int(val)
    if pa.types.is_floating(target_type):
        return float(val)
    if pa.types.is_decimal(target_type):
        d = Decimal(str(val))
        if isinstance(target_type, pa.Decimal128Type):
            quant = Decimal(10) ** -target_type.scale
            return d.quantize(quant)
        return d
    if pa.types.is_timestamp(target_type):
        return _parse_timestamp(val)
    if pa.types.is_date(target_type):
        return _parse_timestamp(val).date()
    return str(val)


def _build_filter_mask(table: pa.Table, rule: FilterRule) -> pa.Array:
    """Evaluate one FilterRule into a boolean PyArrow Array mask."""
    if rule.column not in table.column_names:
        return pa.array([True] * table.num_rows, type=pa.bool_())

    col = table[rule.column]
    op = rule.operator

    if rule.value == "" and op in ("==", "!=", ">", ">=", "<", "<="):
        return pa.array([True] * table.num_rows, type=pa.bool_())

    if op == "==":
        if rule.value is None:
            return pc.is_null(col)
        scalar = pa.scalar(_coerce_value_for_arrow_type(rule.value, col.type), type=col.type)
        return pc.fill_null(pc.equal(col, scalar), False)

    if op == "!=":
        if rule.value is None:
            return pc.is_valid(col)
        scalar = pa.scalar(_coerce_value_for_arrow_type(rule.value, col.type), type=col.type)
        return pc.fill_null(pc.not_equal(col, scalar), True)

    if op in (">", ">=", "<", "<="):
        scalar = pa.scalar(_coerce_value_for_arrow_type(rule.value, col.type), type=col.type)
        cmp_fn = {
            ">": pc.greater,
            ">=": pc.greater_equal,
            "<": pc.less,
            "<=": pc.less_equal,
        }[op]
        return pc.fill_null(cmp_fn(col, scalar), False)

    if op in ("in", "not_in"):
        raw_vals = (
            rule.value
            if isinstance(rule.value, list)
            else [v.strip() for v in str(rule.value).split(",") if v.strip()]
        )
        coerced_vals = [_coerce_value_for_arrow_type(v, col.type) for v in raw_vals]
        value_set = pa.array(coerced_vals, type=col.type)
        in_mask = pc.fill_null(pc.is_in(col, value_set=value_set), False)
        return in_mask if op == "in" else pc.invert(in_mask)

    if op == "contains":
        str_col = col if pa.types.is_string(col.type) or pa.types.is_large_string(col.type) else pc.cast(col, pa.string())
        matched = pc.match_substring(str_col, str(rule.value), ignore_case=True)
        return pc.fill_null(matched, False)

    raise ValueError(f"Unsupported filter operator: {op!r}")


def apply_filters(table: pa.Table, filters: list[FilterRule] | None) -> pa.Table:
    """Apply stacked FilterRules in vectorized C++ PyArrow memory."""
    if not filters or table.num_rows == 0:
        return table

    combined_mask: pa.Array | None = None
    for rule in filters:
        mask = _build_filter_mask(table, rule)
        combined_mask = mask if combined_mask is None else pc.and_kleene(combined_mask, mask)

    if combined_mask is None:
        return table
    return table.filter(combined_mask)


def _cast_chunked_array(col: pa.ChunkedArray, canonical_type: CanonicalType) -> pa.Array | pa.ChunkedArray:
    """Cast an Arrow column cleanly to the requested CanonicalType."""
    target_arrow = canonical_to_arrow(canonical_type)
    if col.type == target_arrow:
        return col

    if canonical_type == "timestamp":
        if pa.types.is_timestamp(col.type):
            return pc.cast(col, target_arrow, safe=False)
        if pa.types.is_date(col.type):
            return pc.cast(col, target_arrow, safe=False)
        # Parse ISO-8601 strings robustly
        parsed = [_parse_timestamp(v) if v is not None else None for v in col.to_pylist()]
        return pa.array(parsed, type=target_arrow)

    if canonical_type == "decimal":
        if pa.types.is_integer(col.type) or pa.types.is_floating(col.type) or pa.types.is_string(col.type):
            quant = Decimal("0.0001")
            decimals = [
                Decimal(str(v)).quantize(quant) if v is not None else None
                for v in col.to_pylist()
            ]
            return pa.array(decimals, type=target_arrow)

    if canonical_type == "bool":
        if pa.types.is_string(col.type) or pa.types.is_large_string(col.type):
            bools = [_parse_bool(v) if v is not None else None for v in col.to_pylist()]
            return pa.array(bools, type=target_arrow)

    if canonical_type == "string":
        return pc.cast(col, pa.string(), safe=False)

    try:
        return pc.cast(col, target_arrow, safe=False)
    except (pa.ArrowInvalid, pa.ArrowNotImplementedError):
        # Fallback element-wise coercion for dirty string numbers etc.
        coerced = [_coerce_value_for_arrow_type(v, target_arrow) for v in col.to_pylist()]
        return pa.array(coerced, type=target_arrow)


def transform_table(table: pa.Table, mappings: list[ColumnMapping] | None) -> pa.Table:
    """Apply column selection, renaming, type casting, and default value injection."""
    if not mappings:
        return table

    selected = [m for m in mappings if m.selected]
    if not selected:
        return table

    output_arrays: list[pa.Array | pa.ChunkedArray] = []
    output_fields: list[pa.Field] = []

    for mapping in selected:
        target_arrow = canonical_to_arrow(mapping.target_type)
        has_default = mapping.default_value is not None and mapping.default_value != ""
        default_scalar = (
            pa.scalar(_coerce_value_for_arrow_type(mapping.default_value, target_arrow), type=target_arrow)
            if has_default
            else None
        )

        if mapping.source_column in table.column_names:
            cast_col = _cast_chunked_array(table[mapping.source_column], mapping.target_type)
            if default_scalar is not None:
                cast_col = pc.coalesce(cast_col, default_scalar)
            output_arrays.append(cast_col)
        else:
            fill_val = (
                _coerce_value_for_arrow_type(mapping.default_value, target_arrow)
                if has_default
                else None
            )
            output_arrays.append(pa.array([fill_val] * table.num_rows, type=target_arrow))

        output_fields.append(pa.field(mapping.target_column, target_arrow))

    return pa.Table.from_arrays(output_arrays, schema=pa.schema(output_fields))
