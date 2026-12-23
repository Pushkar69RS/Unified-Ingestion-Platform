"""Cloud-agnostic storage (fsspec) and secrets provider adapters."""

from __future__ import annotations

import json
import os
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any

import fsspec
from cryptography.fernet import Fernet

DATA_DIR = Path(__file__).resolve().parents[2] / "data"
DATA_DIR.mkdir(parents=True, exist_ok=True)
KEY_FILE = DATA_DIR / ".fernet.key"


def _get_or_create_fernet_key() -> bytes:
    """Return master Fernet key from env or local keyfile."""
    env_key = os.getenv("INGESTION_MASTER_KEY")
    if env_key:
        return env_key.encode("utf-8")
    if KEY_FILE.exists():
        return KEY_FILE.read_bytes().strip()
    key = Fernet.generate_key()
    KEY_FILE.write_bytes(key)
    return key


class CloudProviderAdapter(ABC):
    """Abstract adapter decoupling pipelines from Local, AWS, or Azure SDKs."""

    environment: str

    @abstractmethod
    def get_filesystem(
        self, storage_options: dict[str, Any] | None = None
    ) -> fsspec.AbstractFileSystem:
        """Return an fsspec AbstractFileSystem for the target environment."""

    @abstractmethod
    def normalize_uri(self, base_uri: str, *parts: str) -> str:
        """Join base URI and path segments into a canonical URI or filesystem path."""

    @abstractmethod
    def get_secret(self, secret_ref: str) -> str | None:
        """Resolve a secret by reference from the environment's secret store."""

    @abstractmethod
    def put_secret(self, secret_ref: str, value: str) -> None:
        """Store or update a secret in the environment's secret store."""

    def encrypt_secrets_blob(self, secrets: dict[str, str]) -> str:
        """Encrypt connection secrets dictionary for SQLite control-plane storage."""
        if not secrets:
            return ""
        cipher = Fernet(_get_or_create_fernet_key())
        return cipher.encrypt(json.dumps(secrets).encode("utf-8")).decode("utf-8")

    def decrypt_secrets_blob(self, encrypted_blob: str) -> dict[str, str]:
        """Decrypt connection secrets dictionary from SQLite control-plane storage."""
        if not encrypted_blob:
            return {}
        cipher = Fernet(_get_or_create_fernet_key())
        raw = cipher.decrypt(encrypted_blob.encode("utf-8")).decode("utf-8")
        return json.loads(raw)


class LocalCloudAdapter(CloudProviderAdapter):
    """Local filesystem (`file://`) and `.env`/Fernet-backed secret adapter."""

    environment = "local"

    def get_filesystem(
        self, storage_options: dict[str, Any] | None = None
    ) -> fsspec.AbstractFileSystem:
        return fsspec.filesystem("file", auto_mkdir=True)

    def normalize_uri(self, base_uri: str, *parts: str) -> str:
        cleaned = base_uri.removeprefix("file://")
        base_path = Path(cleaned)
        if not base_path.is_absolute():
            base_path = (DATA_DIR.parent / base_path).resolve()
        for part in parts:
            clean_part = str(part).lstrip("/\\")
            if clean_part:
                base_path = base_path / clean_part
        return str(base_path)

    def get_secret(self, secret_ref: str) -> str | None:
        env_key = secret_ref.upper().replace("-", "_").replace("/", "_")
        return os.getenv(secret_ref) or os.getenv(env_key)

    def put_secret(self, secret_ref: str, value: str) -> None:
        os.environ[secret_ref] = value


class AWSCloudAdapter(CloudProviderAdapter):
    """AWS S3 (`s3://` via s3fs) and AWS Secrets Manager adapter."""

    environment = "aws"

    def get_filesystem(
        self, storage_options: dict[str, Any] | None = None
    ) -> fsspec.AbstractFileSystem:
        opts = dict(storage_options or {})
        try:
            return fsspec.filesystem("s3", **opts)
        except ImportError as exc:
            raise RuntimeError(
                "AWS S3 filesystem requires 's3fs' to be installed. "
                "Install it with: pip install s3fs boto3"
            ) from exc

    def normalize_uri(self, base_uri: str, *parts: str) -> str:
        uri = base_uri.rstrip("/")
        if not uri.startswith("s3://"):
            uri = f"s3://{uri.lstrip('/')}"
        joined = "/".join([uri, *(str(p).strip("/") for p in parts if str(p).strip("/"))])
        return joined

    def get_secret(self, secret_ref: str) -> str | None:
        env_override = os.getenv(f"AWS_SECRET_{secret_ref.upper().replace('-', '_')}")
        if env_override is not None:
            return env_override
        try:
            import boto3  # type: ignore

            client = boto3.client("secretsmanager")
            resp = client.get_secret_value(SecretId=secret_ref)
            return resp.get("SecretString")
        except ImportError as exc:
            raise RuntimeError(
                "AWS Secrets Manager requires 'boto3' to be installed."
            ) from exc

    def put_secret(self, secret_ref: str, value: str) -> None:
        try:
            import boto3  # type: ignore

            client = boto3.client("secretsmanager")
            try:
                client.put_secret_value(SecretId=secret_ref, SecretString=value)
            except client.exceptions.ResourceNotFoundException:
                client.create_secret(Name=secret_ref, SecretString=value)
        except ImportError as exc:
            raise RuntimeError(
                "AWS Secrets Manager requires 'boto3' to be installed."
            ) from exc


class AzureCloudAdapter(CloudProviderAdapter):
    """Azure ADLS Gen2 (`abfs://` via adlfs) and Azure Key Vault adapter."""

    environment = "azure"

    def get_filesystem(
        self, storage_options: dict[str, Any] | None = None
    ) -> fsspec.AbstractFileSystem:
        opts = dict(storage_options or {})
        try:
            return fsspec.filesystem("abfs", **opts)
        except ImportError as exc:
            raise RuntimeError(
                "Azure ADLS Gen2 filesystem requires 'adlfs' to be installed. "
                "Install it with: pip install adlfs azure-identity"
            ) from exc

    def normalize_uri(self, base_uri: str, *parts: str) -> str:
        uri = base_uri.rstrip("/")
        if not (uri.startswith("abfs://") or uri.startswith("abfss://")):
            uri = f"abfs://{uri.lstrip('/')}"
        joined = "/".join([uri, *(str(p).strip("/") for p in parts if str(p).strip("/"))])
        return joined

    def get_secret(self, secret_ref: str) -> str | None:
        env_override = os.getenv(f"AZURE_SECRET_{secret_ref.upper().replace('-', '_')}")
        if env_override is not None:
            return env_override
        vault_url = os.getenv("AZURE_KEY_VAULT_URL")
        if not vault_url:
            raise RuntimeError("AZURE_KEY_VAULT_URL must be configured for Azure Key Vault.")
        try:
            from azure.identity import DefaultAzureCredential  # type: ignore
            from azure.keyvault.secrets import SecretClient  # type: ignore

            client = SecretClient(vault_url=vault_url, credential=DefaultAzureCredential())
            return client.get_secret(secret_ref).value
        except ImportError as exc:
            raise RuntimeError(
                "Azure Key Vault requires 'azure-keyvault-secrets' and 'azure-identity'."
            ) from exc

    def put_secret(self, secret_ref: str, value: str) -> None:
        vault_url = os.getenv("AZURE_KEY_VAULT_URL")
        if not vault_url:
            raise RuntimeError("AZURE_KEY_VAULT_URL must be configured for Azure Key Vault.")
        try:
            from azure.identity import DefaultAzureCredential  # type: ignore
            from azure.keyvault.secrets import SecretClient  # type: ignore

            client = SecretClient(vault_url=vault_url, credential=DefaultAzureCredential())
            client.set_secret(secret_ref, value)
        except ImportError as exc:
            raise RuntimeError(
                "Azure Key Vault requires 'azure-keyvault-secrets' and 'azure-identity'."
            ) from exc


_ADAPTERS: dict[str, CloudProviderAdapter] = {
    "local": LocalCloudAdapter(),
    "aws": AWSCloudAdapter(),
    "azure": AzureCloudAdapter(),
}


def get_cloud_adapter(environment: str) -> CloudProviderAdapter:
    """Resolve the cloud provider adapter for the requested environment."""
    adapter = _ADAPTERS.get(environment.lower())
    if not adapter:
        raise ValueError(f"Unsupported cloud environment: {environment!r}")
    return adapter
