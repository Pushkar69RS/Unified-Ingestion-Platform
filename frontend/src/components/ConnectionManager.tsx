import React, { useState } from "react";
import {
  CheckCircle2,
  Cloud,
  Database,
  Globe,
  HardDrive,
  Loader2,
  Plus,
  Search,
  ShieldCheck,
  Trash2,
  X,
  XCircle,
} from "lucide-react";
import { apiClient } from "../api/client";
import type {
  ColumnMetadata,
  Connection,
  ConnectionCreate,
  ConnectionTestResult,
  EnvironmentType,
} from "../types/pipeline";

interface Props {
  connections: Connection[];
  onRefresh: () => Promise<void>;
}

const CONNECTOR_OPTIONS = [
  { value: "sqlite", label: "SQLite Database" },
  { value: "postgres", label: "PostgreSQL" },
  { value: "file_lake", label: "File / Object Lake (Parquet, CSV, JSON)" },
  { value: "rest_api", label: "Paginated REST API" },
];

const ENV_BADGES: Record<EnvironmentType, { label: string; cls: string }> = {
  local: { label: "LOCAL", cls: "bg-[#F2F2F2] text-[#464646] border-[#D4D4D4]" },
  aws: { label: "AWS", cls: "bg-[#FFF7E6] text-[#9A5B00] border-[#F3D19E]" },
  azure: { label: "AZURE", cls: "bg-[#EFF6FF] text-[#1D4ED8] border-[#BFDBFE]" },
};

function defaultConfigFor(connectorType: string, env: EnvironmentType): Record<string, unknown> {
  if (connectorType === "sqlite") {
    return { database_path: "./data/target_catalog.db" };
  }
  if (connectorType === "postgres") {
    return { host: "localhost", port: 5432, database: "catalog", username: "postgres" };
  }
  if (connectorType === "file_lake") {
    const base_uri =
      env === "aws"
        ? "s3://my-product-lake/curated"
        : env === "azure"
        ? "abfs://curated@myaccount.dfs.core.windows.net/products"
        : "./data/lake_custom";
    return { base_uri, file_format: "parquet" };
  }
  return {
    base_url: "http://127.0.0.1:8000",
    default_endpoint: "/api/mock-catalog/products",
    items_path: "items",
    page_param: "page",
    page_size_param: "page_size",
    api_page_size: 200,
  };
}

export const ConnectionManager: React.FC<Props> = ({ connections, onRefresh }) => {
  const [showForm, setShowForm] = useState(false);
  const [name, setName] = useState("");
  const [connectorType, setConnectorType] = useState("file_lake");
  const [environment, setEnvironment] = useState<EnvironmentType>("local");
  const [config, setConfig] = useState<Record<string, unknown>>(() =>
    defaultConfigFor("file_lake", "local")
  );
  const [secrets, setSecrets] = useState<Record<string, string>>({});
  const [saving, setSaving] = useState(false);
  const [inlineTesting, setInlineTesting] = useState(false);
  const [inlineResult, setInlineResult] = useState<ConnectionTestResult | null>(null);
  const [formError, setFormError] = useState<string | null>(null);
  const [bannerError, setBannerError] = useState<string | null>(null);

  const [testResults, setTestResults] = useState<Record<string, ConnectionTestResult>>({});
  const [testingId, setTestingId] = useState<string | null>(null);
  const [inspectConn, setInspectConn] = useState<Connection | null>(null);
  const [entities, setEntities] = useState<string[]>([]);
  const [selectedEntity, setSelectedEntity] = useState<string>("");
  const [schemaCols, setSchemaCols] = useState<ColumnMetadata[]>([]);
  const [inspectLoading, setInspectLoading] = useState(false);
  const [inspectError, setInspectError] = useState<string | null>(null);

  const handleTypeOrEnvChange = (nextType: string, nextEnv: EnvironmentType) => {
    setConnectorType(nextType);
    setEnvironment(nextEnv);
    setConfig(defaultConfigFor(nextType, nextEnv));
    setSecrets({});
    setInlineResult(null);
  };

  const applyPreset = (preset: "s3" | "azure") => {
    if (preset === "s3") {
      setConnectorType("file_lake");
      setEnvironment("aws");
      setName("AWS S3 Product Lake");
      setConfig({
        base_uri: "s3://acme-product-catalog/curated",
        file_format: "parquet",
        region: "us-east-1",
      });
      setSecrets({});
    } else {
      setConnectorType("file_lake");
      setEnvironment("azure");
      setName("Azure ADLS Gen2 Lake");
      setConfig({
        base_uri: "abfs://catalog@acmelake.dfs.core.windows.net/curated",
        file_format: "parquet",
        account_name: "acmelake",
      });
      setSecrets({});
    }
    setInlineResult(null);
    setFormError(null);
    setShowForm(true);
  };

  const handleTestInline = async () => {
    setInlineTesting(true);
    setInlineResult(null);
    try {
      const payload: ConnectionCreate = {
        name: name || "unsaved-test",
        connector_type: connectorType,
        environment,
        config,
        secrets,
      };
      const res = await apiClient.testInlineConnection(payload);
      setInlineResult(res);
    } catch (err) {
      setInlineResult({
        success: false,
        message: err instanceof Error ? err.message : "Test failed",
        latency_ms: null,
      });
    } finally {
      setInlineTesting(false);
    }
  };

  const handleCreate = async (e: React.FormEvent) => {
    e.preventDefault();
    setFormError(null);
    setSaving(true);
    try {
      const cleanSecrets: Record<string, string> = {};
      for (const [k, v] of Object.entries(secrets)) {
        if (v && v.trim()) cleanSecrets[k] = v.trim();
      }
      await apiClient.createConnection({
        name: name.trim(),
        connector_type: connectorType,
        environment,
        config,
        secrets: cleanSecrets,
      });
      setShowForm(false);
      setName("");
      setSecrets({});
      setInlineResult(null);
      await onRefresh();
    } catch (err) {
      setFormError(err instanceof Error ? err.message : "Failed to save connection");
    } finally {
      setSaving(false);
    }
  };

  const handleTestSaved = async (connId: string) => {
    setTestingId(connId);
    try {
      const res = await apiClient.testConnection(connId);
      setTestResults((prev) => ({ ...prev, [connId]: res }));
    } catch (err) {
      setTestResults((prev) => ({
        ...prev,
        [connId]: {
          success: false,
          message: err instanceof Error ? err.message : "Test error",
          latency_ms: null,
        },
      }));
    } finally {
      setTestingId(null);
    }
  };

  const handleDelete = async (conn: Connection) => {
    setBannerError(null);
    try {
      await apiClient.deleteConnection(conn.id);
      if (inspectConn?.id === conn.id) setInspectConn(null);
      await onRefresh();
    } catch (err) {
      setBannerError(err instanceof Error ? err.message : "Cannot delete connection");
    }
  };

  const handleInspect = async (conn: Connection) => {
    setInspectConn(conn);
    setEntities([]);
    setSelectedEntity("");
    setSchemaCols([]);
    setInspectError(null);
    setInspectLoading(true);
    try {
      const ents = await apiClient.discoverEntities(conn.id);
      setEntities(ents);
      if (ents.length > 0) {
        setSelectedEntity(ents[0]);
        const cols = await apiClient.discoverSchema(conn.id, ents[0]);
        setSchemaCols(cols);
      }
    } catch (err) {
      setInspectError(err instanceof Error ? err.message : "Failed to inspect source");
    } finally {
      setInspectLoading(false);
    }
  };

  const handleSelectEntity = async (entity: string) => {
    if (!inspectConn) return;
    setSelectedEntity(entity);
    setInspectLoading(true);
    setInspectError(null);
    try {
      const cols = await apiClient.discoverSchema(inspectConn.id, entity);
      setSchemaCols(cols);
    } catch (err) {
      setInspectError(err instanceof Error ? err.message : "Failed to load schema");
    } finally {
      setInspectLoading(false);
    }
  };

  return (
    <div className="space-y-4">
      {/* Compact Header & Presets */}
      <div className="flex flex-wrap items-center justify-between gap-3 rounded-md border border-[#E0E0E0] bg-white px-4 py-3">
        <div>
          <h2 className="text-sm font-semibold text-[#1A1A1A]">Connection Profiles</h2>
          <p className="text-[11px] text-[#666666]">
            Fernet-encrypted locally • AWS Secrets Manager &amp; Azure Key Vault compatible
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <button
            onClick={() => applyPreset("s3")}
            className="inline-flex items-center gap-1 rounded border border-[#F3D19E] bg-[#FFF7E6] px-2.5 py-1.5 text-[11px] font-medium text-[#9A5B00] hover:bg-[#FEF0D4]"
          >
            <Cloud className="h-3.5 w-3.5" /> AWS S3 Preset
          </button>
          <button
            onClick={() => applyPreset("azure")}
            className="inline-flex items-center gap-1 rounded border border-[#BFDBFE] bg-[#EFF6FF] px-2.5 py-1.5 text-[11px] font-medium text-[#1D4ED8] hover:bg-[#DBEAFE]"
          >
            <Cloud className="h-3.5 w-3.5" /> Azure ADLS Preset
          </button>
          <button
            onClick={() => {
              setShowForm((v) => !v);
              setFormError(null);
            }}
            className="inline-flex items-center gap-1 rounded bg-[#D04A02] px-3 py-1.5 text-xs font-medium text-white hover:bg-[#B23E02]"
          >
            <Plus className="h-3.5 w-3.5" /> New Connection
          </button>
        </div>
      </div>

      {bannerError && (
        <div className="flex items-center justify-between rounded-md border border-[#F3B8B2] bg-[#FEF2F1] px-3 py-2 text-xs text-[#9E1C10]">
          <span>{bannerError}</span>
          <button onClick={() => setBannerError(null)}>
            <X className="h-3.5 w-3.5" />
          </button>
        </div>
      )}

      {/* Create Connection Drawer */}
      {showForm && (
        <form
          onSubmit={handleCreate}
          className="rounded-md border border-[#D04A02]/50 bg-white p-4 space-y-3"
        >
          <div className="flex items-center justify-between border-b border-[#EEEEEE] pb-2">
            <h3 className="text-xs font-semibold uppercase tracking-wide text-[#1A1A1A]">
              New Connection Profile
            </h3>
            <button
              type="button"
              onClick={() => setShowForm(false)}
              className="text-xs text-[#666666] hover:text-[#1A1A1A]"
            >
              Cancel
            </button>
          </div>

          <div className="grid grid-cols-1 gap-3 md:grid-cols-3">
            <div>
              <label className="block text-[11px] font-medium text-[#464646] mb-1">
                Connection Name
              </label>
              <input
                required
                value={name}
                onChange={(e) => setName(e.target.value)}
                placeholder="e.g., Production Catalog Lake"
                className="w-full rounded border border-[#CCCCCC] px-2.5 py-1.5 text-xs focus:border-[#D04A02] focus:outline-none"
              />
            </div>

            <div>
              <label className="block text-[11px] font-medium text-[#464646] mb-1">
                Connector Type
              </label>
              <select
                value={connectorType}
                onChange={(e) => handleTypeOrEnvChange(e.target.value, environment)}
                className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs focus:border-[#D04A02] focus:outline-none"
              >
                {CONNECTOR_OPTIONS.map((opt) => (
                  <option key={opt.value} value={opt.value}>
                    {opt.label}
                  </option>
                ))}
              </select>
            </div>

            <div>
              <label className="block text-[11px] font-medium text-[#464646] mb-1">
                Cloud Environment Adapter
              </label>
              <select
                value={environment}
                onChange={(e) =>
                  handleTypeOrEnvChange(connectorType, e.target.value as EnvironmentType)
                }
                className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs focus:border-[#D04A02] focus:outline-none"
              >
                <option value="local">Local (file:// + Fernet SQLite)</option>
                <option value="aws">AWS (s3:// + Secrets Manager)</option>
                <option value="azure">Azure (abfs:// + Key Vault)</option>
              </select>
            </div>
          </div>

          <div className="grid grid-cols-1 gap-3 rounded bg-[#F7F7F7] p-3 md:grid-cols-2">
            {connectorType === "sqlite" && (
              <div className="md:col-span-2">
                <label className="block text-[11px] font-medium text-[#464646] mb-1">
                  SQLite Database Path
                </label>
                <input
                  value={String(config.database_path || "")}
                  onChange={(e) => setConfig({ ...config, database_path: e.target.value })}
                  className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs font-mono"
                />
              </div>
            )}

            {connectorType === "postgres" && (
              <>
                <div>
                  <label className="block text-[11px] font-medium text-[#464646] mb-1">Host</label>
                  <input
                    value={String(config.host || "")}
                    onChange={(e) => setConfig({ ...config, host: e.target.value })}
                    className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs"
                  />
                </div>
                <div>
                  <label className="block text-[11px] font-medium text-[#464646] mb-1">Port</label>
                  <input
                    type="number"
                    value={Number(config.port || 5432)}
                    onChange={(e) => setConfig({ ...config, port: Number(e.target.value) })}
                    className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs"
                  />
                </div>
                <div>
                  <label className="block text-[11px] font-medium text-[#464646] mb-1">Database</label>
                  <input
                    value={String(config.database || "")}
                    onChange={(e) => setConfig({ ...config, database: e.target.value })}
                    className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs"
                  />
                </div>
                <div>
                  <label className="block text-[11px] font-medium text-[#464646] mb-1">Username</label>
                  <input
                    value={String(config.username || "")}
                    onChange={(e) => setConfig({ ...config, username: e.target.value })}
                    className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs"
                  />
                </div>
                <div className="md:col-span-2">
                  <label className="block text-[11px] font-medium text-[#464646] mb-1">
                    Password (Encrypted Secret)
                  </label>
                  <input
                    type="password"
                    value={secrets.password || ""}
                    onChange={(e) => setSecrets({ ...secrets, password: e.target.value })}
                    placeholder="Stored encrypted via CloudProviderAdapter"
                    className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs"
                  />
                </div>
              </>
            )}

            {connectorType === "file_lake" && (
              <>
                <div>
                  <label className="block text-[11px] font-medium text-[#464646] mb-1">
                    Base URI (
                    {environment === "aws"
                      ? "s3://"
                      : environment === "azure"
                      ? "abfs://"
                      : "file:// or ./path"}
                    )
                  </label>
                  <input
                    value={String(config.base_uri || "")}
                    onChange={(e) => setConfig({ ...config, base_uri: e.target.value })}
                    className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs font-mono"
                  />
                </div>
                <div>
                  <label className="block text-[11px] font-medium text-[#464646] mb-1">
                    Default Format
                  </label>
                  <select
                    value={String(config.file_format || "parquet")}
                    onChange={(e) => setConfig({ ...config, file_format: e.target.value })}
                    className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs"
                  >
                    <option value="parquet">Parquet (Snappy)</option>
                    <option value="csv">CSV</option>
                    <option value="json">JSON Lines (.jsonl)</option>
                  </select>
                </div>
                {environment === "aws" && (
                  <>
                    <div>
                      <label className="block text-[11px] font-medium text-[#464646] mb-1">
                        AWS Access Key ID (optional if IAM role)
                      </label>
                      <input
                        value={secrets.aws_access_key_id || ""}
                        onChange={(e) =>
                          setSecrets({ ...secrets, aws_access_key_id: e.target.value })
                        }
                        className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs font-mono"
                      />
                    </div>
                    <div>
                      <label className="block text-[11px] font-medium text-[#464646] mb-1">
                        AWS Secret Access Key
                      </label>
                      <input
                        type="password"
                        value={secrets.aws_secret_access_key || ""}
                        onChange={(e) =>
                          setSecrets({ ...secrets, aws_secret_access_key: e.target.value })
                        }
                        className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs"
                      />
                    </div>
                  </>
                )}
                {environment === "azure" && (
                  <>
                    <div>
                      <label className="block text-[11px] font-medium text-[#464646] mb-1">
                        Storage Account Name
                      </label>
                      <input
                        value={String(config.account_name || "")}
                        onChange={(e) => setConfig({ ...config, account_name: e.target.value })}
                        className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs"
                      />
                    </div>
                    <div>
                      <label className="block text-[11px] font-medium text-[#464646] mb-1">
                        SAS Token or Account Key (optional if Managed Identity)
                      </label>
                      <input
                        type="password"
                        value={secrets.sas_token || ""}
                        onChange={(e) => setSecrets({ ...secrets, sas_token: e.target.value })}
                        className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs"
                      />
                    </div>
                  </>
                )}
              </>
            )}

            {connectorType === "rest_api" && (
              <>
                <div>
                  <label className="block text-[11px] font-medium text-[#464646] mb-1">
                    Base URL
                  </label>
                  <input
                    value={String(config.base_url || "")}
                    onChange={(e) => setConfig({ ...config, base_url: e.target.value })}
                    className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs font-mono"
                  />
                </div>
                <div>
                  <label className="block text-[11px] font-medium text-[#464646] mb-1">
                    Default Endpoint Path
                  </label>
                  <input
                    value={String(config.default_endpoint || "")}
                    onChange={(e) => setConfig({ ...config, default_endpoint: e.target.value })}
                    className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs font-mono"
                  />
                </div>
                <div>
                  <label className="block text-[11px] font-medium text-[#464646] mb-1">
                    JSON Items Path
                  </label>
                  <input
                    value={String(config.items_path || "items")}
                    onChange={(e) => setConfig({ ...config, items_path: e.target.value })}
                    className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs font-mono"
                  />
                </div>
                <div>
                  <label className="block text-[11px] font-medium text-[#464646] mb-1">
                    Bearer Token (Encrypted Secret)
                  </label>
                  <input
                    type="password"
                    value={secrets.bearer_token || ""}
                    onChange={(e) => setSecrets({ ...secrets, bearer_token: e.target.value })}
                    placeholder="Optional"
                    className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs"
                  />
                </div>
              </>
            )}
          </div>

          {formError && (
            <div className="rounded border border-[#F3B8B2] bg-[#FEF2F1] px-3 py-1.5 text-xs text-[#9E1C10]">
              {formError}
            </div>
          )}

          {inlineResult && (
            <div
              className={`flex items-center gap-2 rounded border px-3 py-1.5 text-xs ${
                inlineResult.success
                  ? "border-emerald-200 bg-emerald-50 text-emerald-800"
                  : "border-[#F3B8B2] bg-[#FEF2F1] text-[#9E1C10]"
              }`}
            >
              {inlineResult.success ? (
                <CheckCircle2 className="h-3.5 w-3.5 shrink-0" />
              ) : (
                <XCircle className="h-3.5 w-3.5 shrink-0" />
              )}
              <span>
                {inlineResult.message}
                {inlineResult.latency_ms != null && ` (${inlineResult.latency_ms} ms)`}
              </span>
            </div>
          )}

          <div className="flex items-center justify-end gap-2">
            <button
              type="button"
              onClick={handleTestInline}
              disabled={inlineTesting}
              className="inline-flex items-center gap-1.5 rounded border border-[#CCCCCC] bg-white px-3 py-1.5 text-xs font-medium text-[#2D2D2D] hover:bg-[#F5F5F5]"
            >
              {inlineTesting && <Loader2 className="h-3.5 w-3.5 animate-spin" />}
              Test Connectivity
            </button>
            <button
              type="submit"
              disabled={saving}
              className="inline-flex items-center gap-1.5 rounded bg-[#D04A02] px-4 py-1.5 text-xs font-medium text-white hover:bg-[#B23E02] disabled:opacity-60"
            >
              {saving && <Loader2 className="h-3.5 w-3.5 animate-spin" />}
              Save Connection
            </button>
          </div>
        </form>
      )}

      {/* Compact Connection Cards */}
      <div className="grid grid-cols-1 gap-3 lg:grid-cols-2">
        {connections.map((conn) => {
          const badge = ENV_BADGES[conn.environment];
          const testRes = testResults[conn.id];
          const isTesting = testingId === conn.id;
          return (
            <div
              key={conn.id}
              className="flex flex-col justify-between rounded-md border border-[#E0E0E0] bg-white p-3.5 transition hover:border-[#D04A02]/60"
            >
              <div>
                <div className="flex items-start justify-between gap-2">
                  <div className="flex items-center gap-2.5">
                    <div className="flex h-8 w-8 items-center justify-center rounded bg-[#FDF3EE] text-[#D04A02]">
                      {conn.connector_type === "file_lake" ? (
                        <HardDrive className="h-4 w-4" />
                      ) : conn.connector_type === "rest_api" ? (
                        <Globe className="h-4 w-4" />
                      ) : (
                        <Database className="h-4 w-4" />
                      )}
                    </div>
                    <div>
                      <h3 className="text-xs font-semibold text-[#1A1A1A]">{conn.name}</h3>
                      <div className="mt-0.5 flex items-center gap-1.5 text-[11px] text-[#666666]">
                        <span className="font-mono uppercase font-semibold text-[#D04A02]">
                          {conn.connector_type}
                        </span>
                        <span>•</span>
                        <span
                          className={`rounded border px-1.5 py-0 text-[10px] font-semibold ${badge.cls}`}
                        >
                          {badge.label}
                        </span>
                        {conn.has_secrets && (
                          <span className="inline-flex items-center gap-1 text-emerald-700">
                            <ShieldCheck className="h-3 w-3" /> Encrypted
                          </span>
                        )}
                      </div>
                    </div>
                  </div>
                  <button
                    onClick={() => handleDelete(conn)}
                    title="Delete connection"
                    className="rounded p-1 text-[#888888] hover:bg-[#FEF2F1] hover:text-[#E0301E]"
                  >
                    <Trash2 className="h-3.5 w-3.5" />
                  </button>
                </div>

                <div className="mt-2.5 rounded bg-[#F7F7F7] px-2.5 py-1.5 font-mono text-[11px] text-[#464646] break-all">
                  {Object.entries(conn.config)
                    .slice(0, 3)
                    .map(([k, v]) => (
                      <div key={k} className="truncate">
                        <span className="text-[#888888]">{k}:</span> {String(v)}
                      </div>
                    ))}
                </div>

                {testRes && (
                  <div
                    className={`mt-2 flex items-center gap-1.5 rounded border px-2.5 py-1 text-[11px] ${
                      testRes.success
                        ? "border-emerald-200 bg-emerald-50 text-emerald-800"
                        : "border-[#F3B8B2] bg-[#FEF2F1] text-[#9E1C10]"
                    }`}
                  >
                    {testRes.success ? (
                      <CheckCircle2 className="h-3.5 w-3.5 shrink-0" />
                    ) : (
                      <XCircle className="h-3.5 w-3.5 shrink-0" />
                    )}
                    <span className="truncate">{testRes.message}</span>
                    {testRes.latency_ms != null && (
                      <span className="ml-auto font-mono tabular-nums opacity-75">
                        {testRes.latency_ms}ms
                      </span>
                    )}
                  </div>
                )}
              </div>

              <div className="mt-3 flex items-center justify-end gap-2 border-t border-[#F0F0F0] pt-2.5">
                <button
                  onClick={() => handleInspect(conn)}
                  className="inline-flex items-center gap-1 rounded border border-[#CCCCCC] px-2.5 py-1 text-[11px] font-medium text-[#2D2D2D] hover:bg-[#F5F5F5]"
                >
                  <Search className="h-3 w-3" /> Inspect Schema
                </button>
                <button
                  onClick={() => handleTestSaved(conn.id)}
                  disabled={isTesting}
                  className="inline-flex items-center gap-1 rounded bg-[#2D2D2D] px-2.5 py-1 text-[11px] font-medium text-white hover:bg-[#1A1A1A] disabled:opacity-60"
                >
                  {isTesting && <Loader2 className="h-3 w-3 animate-spin" />}
                  Test
                </button>
              </div>
            </div>
          );
        })}
      </div>

      {/* Compact Schema Explorer */}
      {inspectConn && (
        <div className="rounded-md border border-[#E0E0E0] bg-white p-4 space-y-3">
          <div className="flex items-center justify-between border-b border-[#EEEEEE] pb-2">
            <div>
              <h3 className="text-xs font-semibold text-[#1A1A1A]">
                Schema Explorer — {inspectConn.name}
              </h3>
            </div>
            <button
              onClick={() => setInspectConn(null)}
              className="text-xs text-[#666666] hover:text-[#1A1A1A]"
            >
              Close
            </button>
          </div>

          {inspectError && (
            <div className="rounded border border-[#F3B8B2] bg-[#FEF2F1] px-3 py-1.5 text-xs text-[#9E1C10]">
              {inspectError}
            </div>
          )}

          <div className="flex flex-wrap gap-1.5">
            {entities.map((ent) => (
              <button
                key={ent}
                onClick={() => handleSelectEntity(ent)}
                className={`rounded border px-2.5 py-1 text-[11px] font-mono transition ${
                  selectedEntity === ent
                    ? "border-[#D04A02] bg-[#FDF3EE] text-[#A83800] font-semibold"
                    : "border-[#D4D4D4] bg-white text-[#464646] hover:bg-[#F5F5F5]"
                }`}
              >
                {ent}
              </button>
            ))}
            {!inspectLoading && entities.length === 0 && !inspectError && (
              <span className="text-xs text-[#666666]">No entities discovered yet.</span>
            )}
          </div>

          {inspectLoading ? (
            <div className="flex items-center gap-2 py-3 text-xs text-[#666666]">
              <Loader2 className="h-3.5 w-3.5 animate-spin" /> Inspecting schema...
            </div>
          ) : (
            schemaCols.length > 0 && (
              <div className="overflow-x-auto rounded border border-[#E0E0E0]">
                <table className="min-w-full divide-y divide-[#E0E0E0] text-xs">
                  <thead className="bg-[#F7F7F7] text-[#464646]">
                    <tr>
                      <th className="px-3 py-1.5 text-left font-semibold">Column</th>
                      <th className="px-3 py-1.5 text-left font-semibold">Native Type</th>
                      <th className="px-3 py-1.5 text-left font-semibold">Canonical Type</th>
                      <th className="px-3 py-1.5 text-left font-semibold">Sample Values</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-[#EFEFEF] bg-white">
                    {schemaCols.map((col) => (
                      <tr key={col.name}>
                        <td className="px-3 py-1.5 font-mono font-medium text-[#1A1A1A]">
                          {col.name}
                        </td>
                        <td className="px-3 py-1.5 font-mono text-[#666666]">{col.native_type}</td>
                        <td className="px-3 py-1.5">
                          <span className="rounded bg-[#FDF3EE] px-1.5 py-0.5 font-mono text-[11px] text-[#A83800]">
                            {col.canonical_type}
                          </span>
                        </td>
                        <td className="px-3 py-1.5 font-mono text-[#666666] truncate max-w-md">
                          {col.sample_values.map((v) => String(v)).join(", ")}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )
          )}
        </div>
      )}
    </div>
  );
};
