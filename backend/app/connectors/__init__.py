"""Pluggable connector registry and concrete source/target implementations."""

from app.connectors.base import BaseSource, BaseTarget, ConnectorRegistry

# Import connectors so decorators register them on startup
from app.connectors import file_lake, rest_api, sqlite_postgres  # noqa: F401

__all__ = ["BaseSource", "BaseTarget", "ConnectorRegistry"]
