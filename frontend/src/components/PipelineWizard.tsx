import React, { useEffect, useRef, useState } from "react";
import {
  ArrowRight,
  Check,
  Cloud,
  Database,
  Eye,
  Filter,
  Gauge,
  Layers,
  Loader2,
  Play,
  Plus,
  RotateCcw,
  Save,
  Sliders,
  Trash2,
} from "lucide-react";
import { apiClient } from "../api/client";
import type {
  CanonicalType,
  ColumnMapping,
  ColumnMetadata,
  Connection,
  EnvironmentType,
  FilterOperator,
  FilterRule,
  Pipeline,
  PipelineSpec,
  PreviewResponse,
  WatermarkState,
  WriteMode,
} from "../types/pipeline";

interface Props {
  connections: Connection[];
  pipelines: Pipeline[];
  onRefreshPipelines: () => Promise<void>;
  onLaunchedRun: (runId: string) => void;
}

const STEPS = [
  { id: 1, title: "Source & Target", icon: Database },
  { id: 2, title: "Schema & Cast", icon: Layers },
  { id: 3, title: "Catalog Filters", icon: Filter },
  { id: 4, title: "Volume & State", icon: Gauge },
  { id: 5, title: "Preview & Run", icon: Eye },
];

const CANONICAL_TYPES: CanonicalType[] = [
  "string",
  "int64",
  "float64",
  "decimal",
  "bool",
  "timestamp",
];

const FILTER_OPERATORS: { value: FilterOperator; label: string }[] = [
  { value: "==", label: "== (equals)" },
  { value: "!=", label: "!= (not equals)" },
  { value: ">", label: "> (greater than)" },
  { value: ">=", label: ">= (at least)" },
  { value: "<", label: "< (less than)" },
  { value: "<=", label: "<= (at most)" },
  { value: "in", label: "in (comma list)" },
  { value: "not_in", label: "not_in (comma list)" },
  { value: "contains", label: "contains (text)" },
];

function nextUniquePipelineName(existingPipelines: Pipeline[]): string {
  const base = "Product Catalog Migration";
  const taken = new Set(existingPipelines.map((p) => p.name.toLowerCase()));
  if (!taken.has(base.toLowerCase())) return base;
  let n = 2;
  while (taken.has(`${base} ${n}`.toLowerCase())) n += 1;
  return `${base} ${n}`;
}

function emptySpec(connections: Connection[], existingPipelines: Pipeline[] = []): PipelineSpec {
  const validSources = connections.filter((c) =>
    ["sqlite", "postgres", "file_lake", "rest_api"].includes(c.connector_type)
  );
  const validTargets = connections.filter((c) =>
    ["sqlite", "postgres", "file_lake"].includes(c.connector_type)
  );
  const defaultSrc =
    validSources.find((c) => c.connector_type === "sqlite") || validSources[0];
  const defaultTgt =
    validTargets.find((c) => c.connector_type === "file_lake" && c.name.includes("Target")) ||
    validTargets[validTargets.length - 1];
  return {
    name: nextUniquePipelineName(existingPipelines),
    description: "Streaming PyArrow ingestion pipeline",
    environment: "local",
    source_connection_id: defaultSrc?.id || "",
    source_entity: "products",
    target_connection_id: defaultTgt?.id || "",
    target_entity: "curated_products",
    write_mode: "overwrite",
    primary_keys: ["product_id"],
    column_mappings: [],
    filters: [],
    volume_controls: {
      batch_size: 500,
      max_rows_limit: null,
      rate_limit_rows_per_sec: null,
      incremental_column: "updated_at",
      partition_by: ["category"],
    },
  };
}

export const PipelineWizard: React.FC<Props> = ({
  connections,
  pipelines,
  onRefreshPipelines,
  onLaunchedRun,
}) => {
  const [step, setStep] = useState(1);
  const [editingPipelineId, setEditingPipelineId] = useState<string | null>(null);
  const [spec, setSpec] = useState<PipelineSpec>(() => emptySpec(connections, pipelines));
  const nameInputRef = useRef<HTMLInputElement | null>(null);

  const [entities, setEntities] = useState<string[]>([]);
  const [entitiesLoading, setEntitiesLoading] = useState(false);
  const [entitiesReadyForConn, setEntitiesReadyForConn] = useState<string>("");
  const [discoveredSchema, setDiscoveredSchema] = useState<ColumnMetadata[]>([]);
  const [schemaLoading, setSchemaLoading] = useState(false);

  const [preview, setPreview] = useState<PreviewResponse | null>(null);
  const [previewLoading, setPreviewLoading] = useState(false);
  const [previewError, setPreviewError] = useState<string | null>(null);

  const [watermark, setWatermark] = useState<WatermarkState | null>(null);
  const [saving, setSaving] = useState(false);
  const [launching, setLaunching] = useState(false);
  const [actionError, setActionError] = useState<string | null>(null);
  const [saveNotice, setSaveNotice] = useState<string | null>(null);

  const sourceConn = connections.find((c) => c.id === spec.source_connection_id);
  const targetConn = connections.find((c) => c.id === spec.target_connection_id);
  const supportsPushdown =
    sourceConn?.connector_type === "sqlite" || sourceConn?.connector_type === "postgres";

  // Sync default source & target connection IDs once async connections load
  useEffect(() => {
    if (connections.length === 0) return;
    const validSources = connections.filter((c) =>
      ["sqlite", "postgres", "file_lake", "rest_api"].includes(c.connector_type)
    );
    const validTargets = connections.filter((c) =>
      ["sqlite", "postgres", "file_lake"].includes(c.connector_type)
    );
    const srcValid = validSources.some((c) => c.id === spec.source_connection_id);
    const tgtValid = validTargets.some((c) => c.id === spec.target_connection_id);

    if (!srcValid || !tgtValid) {
      const defaults = emptySpec(connections, pipelines);
      setSpec((prev) => ({
        ...prev,
        source_connection_id: srcValid
          ? prev.source_connection_id
          : defaults.source_connection_id || validSources[0]?.id || "",
        target_connection_id: tgtValid
          ? prev.target_connection_id
          : defaults.target_connection_id || validTargets[0]?.id || "",
      }));
    }
  }, [connections, pipelines, spec.source_connection_id, spec.target_connection_id]);

  // Discover entities when source connection changes (prevents stale-entity schema race)
  useEffect(() => {
    if (!spec.source_connection_id) return;
    let cancelled = false;
    const connId = spec.source_connection_id;
    setEntitiesLoading(true);
    setActionError(null);
    apiClient
      .discoverEntities(connId)
      .then((ents) => {
        if (cancelled) return;
        setEntities(ents);
        setEntitiesReadyForConn(connId);
        if (ents.length > 0 && !ents.includes(spec.source_entity)) {
          setSpec((prev) => ({ ...prev, source_entity: ents[0], column_mappings: [] }));
        }
      })
      .catch(() => {
        if (cancelled) return;
        setEntities([]);
        setEntitiesReadyForConn(connId);
      })
      .finally(() => {
        if (!cancelled) setEntitiesLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [spec.source_connection_id]);

  // Load watermark when editing an existing pipeline
  useEffect(() => {
    if (!editingPipelineId) {
      setWatermark(null);
      return;
    }
    apiClient
      .getWatermark(editingPipelineId)
      .then(setWatermark)
      .catch(() => setWatermark(null));
  }, [editingPipelineId]);

  const loadSchemaIntoMappings = async (overwriteMappings: boolean) => {
    if (!spec.source_connection_id || !spec.source_entity) return;
    setSchemaLoading(true);
    try {
      const cols = await apiClient.discoverSchema(
        spec.source_connection_id,
        spec.source_entity
      );
      setDiscoveredSchema(cols);
      if (overwriteMappings || spec.column_mappings.length === 0) {
        const mappings: ColumnMapping[] = cols.map((c) => ({
          source_column: c.name,
          target_column: c.name,
          target_type: c.canonical_type,
          selected: true,
          default_value: null,
        }));
        setSpec((prev) => ({ ...prev, column_mappings: mappings }));
      }
    } catch (err) {
      setActionError(err instanceof Error ? err.message : "Schema discovery failed");
    } finally {
      setSchemaLoading(false);
    }
  };

  // Only inspect schema after entities for the current source connection have resolved
  useEffect(() => {
    if (
      spec.source_connection_id &&
      spec.source_entity &&
      !entitiesLoading &&
      entitiesReadyForConn === spec.source_connection_id &&
      (entities.length === 0 || entities.includes(spec.source_entity))
    ) {
      loadSchemaIntoMappings(spec.column_mappings.length === 0);
    }
  }, [
    spec.source_connection_id,
    spec.source_entity,
    entitiesLoading,
    entitiesReadyForConn,
  ]);

  const handleLoadPipeline = (pipe: Pipeline) => {
    setEditingPipelineId(pipe.id);
    setSpec({
      name: pipe.name,
      description: pipe.description,
      environment: pipe.environment,
      source_connection_id: pipe.source_connection_id,
      source_entity: pipe.source_entity,
      target_connection_id: pipe.target_connection_id,
      target_entity: pipe.target_entity,
      write_mode: pipe.write_mode,
      primary_keys: pipe.primary_keys,
      column_mappings: pipe.column_mappings,
      filters: pipe.filters,
      volume_controls: pipe.volume_controls,
    });
    setPreview(null);
    setSaveNotice(null);
    setActionError(null);
    setStep(1);
  };

  const handleNewPipeline = () => {
    setEditingPipelineId(null);
    setSpec(emptySpec(connections, pipelines));
    setPreview(null);
    setSaveNotice("New pipeline draft ready — configure Steps 1–5 and save on Step 5.");
    setActionError(null);
    setStep(1);
    setTimeout(() => {
      nameInputRef.current?.focus();
      nameInputRef.current?.select();
    }, 40);
  };

  const handleDeletePipeline = async (id: string) => {
    setActionError(null);
    try {
      await apiClient.deletePipeline(id);
      if (editingPipelineId === id) {
        setEditingPipelineId(null);
        setSpec(emptySpec(connections, pipelines.filter((p) => p.id !== id)));
        setStep(1);
      }
      await onRefreshPipelines();
    } catch (err) {
      setActionError(err instanceof Error ? err.message : "Failed to delete pipeline.");
    }
  };

  const updateMapping = (idx: number, patch: Partial<ColumnMapping>) => {
    setSpec((prev) => {
      const next = [...prev.column_mappings];
      next[idx] = { ...next[idx], ...patch };
      return { ...prev, column_mappings: next };
    });
  };

  const addVirtualColumn = () => {
    setSpec((prev) => ({
      ...prev,
      column_mappings: [
        ...prev.column_mappings,
        {
          source_column: "tenant_region",
          target_column: "tenant_region",
          target_type: "string",
          selected: true,
          default_value: "US-EAST",
        },
      ],
    }));
  };

  const addFilter = () => {
    const firstCol = discoveredSchema[0]?.name || "category";
    setSpec((prev) => ({
      ...prev,
      filters: [...prev.filters, { column: firstCol, operator: "==", value: "" }],
    }));
  };

  const updateFilter = (idx: number, patch: Partial<FilterRule>) => {
    setSpec((prev) => {
      const next = [...prev.filters];
      next[idx] = { ...next[idx], ...patch };
      return { ...prev, filters: next };
    });
  };

  const removeFilter = (idx: number) => {
    setSpec((prev) => ({
      ...prev,
      filters: prev.filters.filter((_, i) => i !== idx),
    }));
  };

  const applyFilterPreset = (preset: "electronics" | "apparel" | "low_stock") => {
    if (preset === "electronics") {
      setSpec((prev) => ({
        ...prev,
        filters: [
          { column: "category", operator: "==", value: "Electronics" },
          { column: "is_active", operator: "==", value: "1" },
          { column: "price_usd", operator: ">=", value: "25" },
        ],
      }));
    } else if (preset === "apparel") {
      setSpec((prev) => ({
        ...prev,
        filters: [
          { column: "category", operator: "in", value: "Apparel,Sports & Outdoors" },
          { column: "rating", operator: ">=", value: "4.0" },
        ],
      }));
    } else {
      setSpec((prev) => ({
        ...prev,
        filters: [
          { column: "stock_qty", operator: "<", value: "50" },
          { column: "is_active", operator: "==", value: "1" },
        ],
      }));
    }
  };

  const togglePartitionCol = (colName: string) => {
    setSpec((prev) => {
      const exists = prev.volume_controls.partition_by.includes(colName);
      const next = exists
        ? prev.volume_controls.partition_by.filter((c) => c !== colName)
        : [...prev.volume_controls.partition_by, colName];
      return {
        ...prev,
        volume_controls: { ...prev.volume_controls, partition_by: next },
      };
    });
  };

  const validateSpec = (): string | null => {
    if (!spec.name.trim()) return "Pipeline Name cannot be empty.";
    if (!spec.source_connection_id) return "Select a valid Source Connection in Step 1.";
    if (!spec.source_entity.trim()) return "Select a Source Entity in Step 1.";
    if (!spec.target_connection_id) return "Select a valid Target Connection in Step 1.";
    if (!spec.target_entity.trim()) return "Target Entity / Table cannot be empty.";
    if (spec.write_mode === "upsert" && spec.primary_keys.length === 0) {
      return "Upsert mode requires at least one Primary Key column in Step 1.";
    }
    if (spec.column_mappings.length > 0 && !spec.column_mappings.some((m) => m.selected)) {
      return "Select at least one column in Step 2.";
    }
    return null;
  };

  const runLivePreview = async () => {
    setPreviewError(null);
    const err = validateSpec();
    if (err) {
      setPreviewError(err);
      return;
    }
    setPreviewLoading(true);
    try {
      const res = await apiClient.previewPipeline(spec, 100);
      setPreview(res);
    } catch (e) {
      setPreviewError(e instanceof Error ? e.message : "Preview failed");
    } finally {
      setPreviewLoading(false);
    }
  };

  const savePipelineOnly = async (): Promise<Pipeline | null> => {
    setActionError(null);
    setSaveNotice(null);
    const err = validateSpec();
    if (err) {
      setActionError(err);
      return null;
    }
    setSaving(true);
    try {
      const cleanSpec: PipelineSpec = {
        ...spec,
        name: spec.name.trim(),
        target_entity: spec.target_entity.trim(),
      };
      const saved = editingPipelineId
        ? await apiClient.updatePipeline(editingPipelineId, cleanSpec)
        : await apiClient.createPipeline(cleanSpec);
      setEditingPipelineId(saved.id);
      await onRefreshPipelines();
      setSaveNotice(`Saved pipeline "${saved.name}"`);
      return saved;
    } catch (e) {
      setActionError(e instanceof Error ? e.message : "Failed to save pipeline");
      return null;
    } finally {
      setSaving(false);
    }
  };

  const handleSaveAndLaunch = async () => {
    setLaunching(true);
    try {
      const saved = await savePipelineOnly();
      if (!saved) return;
      const run = await apiClient.runPipeline(saved.id);
      onLaunchedRun(run.id);
    } catch (e) {
      setActionError(e instanceof Error ? e.message : "Failed to launch run");
    } finally {
      setLaunching(false);
    }
  };

  const targetColNames = spec.column_mappings
    .filter((m) => m.selected)
    .map((m) => m.target_column);

  return (
    <div className="space-y-3">
      {/* Compact Saved Pipelines Strip */}
      <div className="rounded-md border border-[#E0E0E0] bg-white px-4 py-2.5">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex flex-wrap items-center gap-2">
            <span className="text-xs font-semibold text-[#1A1A1A]">Saved Pipelines:</span>
            {pipelines.length === 0 ? (
              <span className="text-[11px] text-[#888888]">
                None saved yet — build below and save on Step 5
              </span>
            ) : (
              pipelines.map((p) => {
                const active = editingPipelineId === p.id;
                return (
                  <div
                    key={p.id}
                    className={`inline-flex items-center gap-1.5 rounded border px-2.5 py-1 text-[11px] transition ${
                      active
                        ? "border-[#D04A02] bg-[#FDF3EE] text-[#A83800] font-semibold"
                        : "border-[#D4D4D4] bg-[#FAFAFA] text-[#2D2D2D] hover:bg-[#F0F0F0]"
                    }`}
                  >
                    <button onClick={() => handleLoadPipeline(p)} className="text-left">
                      {p.name}
                    </button>
                    <button
                      onClick={() => handleDeletePipeline(p.id)}
                      title="Delete pipeline"
                      className="text-[#888888] hover:text-[#E0301E]"
                    >
                      <Trash2 className="h-3 w-3" />
                    </button>
                  </div>
                );
              })
            )}
          </div>
          <button
            onClick={handleNewPipeline}
            className="inline-flex items-center gap-1 rounded bg-[#D04A02] px-2.5 py-1 text-[11px] font-medium text-white hover:bg-[#B23E02]"
          >
            <Plus className="h-3.5 w-3.5" /> New Pipeline
          </button>
        </div>
      </div>

      {/* Sleek Horizontal 5-Step Strip */}
      <div className="grid grid-cols-5 rounded-md border border-[#E0E0E0] bg-white overflow-hidden divide-x divide-[#E0E0E0]">
        {STEPS.map((s) => {
          const Icon = s.icon;
          const isCurrent = step === s.id;
          const isDone = step > s.id;
          return (
            <button
              key={s.id}
              onClick={() => setStep(s.id)}
              className={`flex items-center gap-2 px-3 py-2 text-left transition ${
                isCurrent
                  ? "bg-[#1A1A1A] text-white border-b-2 border-b-[#D04A02]"
                  : isDone
                  ? "bg-[#FDF3EE] text-[#A83800]"
                  : "bg-white text-[#464646] hover:bg-[#FAFAFA]"
              }`}
            >
              <span
                className={`flex h-5 w-5 shrink-0 items-center justify-center rounded-full text-[10px] font-bold ${
                  isCurrent
                    ? "bg-[#D04A02] text-white"
                    : isDone
                    ? "bg-[#D04A02] text-white"
                    : "bg-[#EAEAEA] text-[#464646]"
                }`}
              >
                {isDone ? <Check className="h-3 w-3" /> : s.id}
              </span>
              <span className="flex items-center gap-1 text-[11px] font-semibold truncate">
                <Icon className="h-3 w-3 shrink-0 hidden sm:inline" />
                <span className="truncate">{s.title}</span>
              </span>
            </button>
          );
        })}
      </div>

      {/* Main Workspace Card */}
      <div className="rounded-md border border-[#E0E0E0] bg-white p-4 space-y-4">
        <div className="flex flex-wrap items-center justify-between gap-2 border-b border-[#EFEFEF] pb-2">
          <span
            className={`inline-flex items-center rounded px-2 py-0.5 text-[11px] font-semibold ${
              editingPipelineId
                ? "bg-[#FFF7E6] text-[#9A5B00] border border-[#F3D19E]"
                : "bg-[#FDF3EE] text-[#A83800] border border-[#F0B999]"
            }`}
          >
            {editingPipelineId ? `Editing: ${spec.name}` : "New Pipeline Draft"}
          </span>
          <span className="text-[11px] text-[#888888]">Step {step} of 5</span>
        </div>

        {actionError && (
          <div className="rounded border border-[#F3B8B2] bg-[#FEF2F1] px-3 py-1.5 text-xs text-[#9E1C10]">
            {actionError}
          </div>
        )}
        {saveNotice && (
          <div className="rounded border border-emerald-200 bg-emerald-50 px-3 py-1.5 text-xs text-emerald-800">
            {saveNotice}
          </div>
        )}

        {step === 1 && (
          <div className="space-y-4">
            <div className="grid grid-cols-1 gap-3 md:grid-cols-3">
              <div className="md:col-span-2">
                <label className="block text-[11px] font-medium text-[#464646] mb-1">
                  Pipeline Name
                </label>
                <input
                  ref={nameInputRef}
                  value={spec.name}
                  onChange={(e) => setSpec({ ...spec, name: e.target.value })}
                  className="w-full rounded border border-[#CCCCCC] px-2.5 py-1.5 text-xs focus:border-[#D04A02] focus:outline-none"
                />
              </div>
              <div>
                <label className="block text-[11px] font-medium text-[#464646] mb-1">
                  Cloud Execution Adapter
                </label>
                <select
                  value={spec.environment}
                  onChange={(e) =>
                    setSpec({ ...spec, environment: e.target.value as EnvironmentType })
                  }
                  className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs focus:border-[#D04A02] focus:outline-none"
                >
                  <option value="local">Local (file:// + Fernet)</option>
                  <option value="aws">AWS (s3:// + Secrets Manager)</option>
                  <option value="azure">Azure (abfs:// + Key Vault)</option>
                </select>
              </div>
              <div className="md:col-span-3">
                <label className="block text-[11px] font-medium text-[#464646] mb-1">
                  Description
                </label>
                <input
                  value={spec.description}
                  onChange={(e) => setSpec({ ...spec, description: e.target.value })}
                  className="w-full rounded border border-[#CCCCCC] px-2.5 py-1.5 text-xs focus:border-[#D04A02] focus:outline-none"
                />
              </div>
            </div>

            <div className="grid grid-cols-1 gap-4 md:grid-cols-2">
              <div className="rounded border border-[#E0E0E0] bg-[#FAFAFA] p-3 space-y-2.5">
                <div className="text-[11px] font-bold uppercase tracking-wider text-[#D04A02]">
                  Source
                </div>
                <div>
                  <label className="block text-[11px] font-medium text-[#464646] mb-1">
                    Source Connection
                  </label>
                  <select
                    value={spec.source_connection_id}
                    onChange={(e) =>
                      setSpec({
                        ...spec,
                        source_connection_id: e.target.value,
                        column_mappings: [],
                      })
                    }
                    className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs"
                  >
                    {connections
                      .filter((c) =>
                        ["sqlite", "postgres", "file_lake", "rest_api"].includes(c.connector_type)
                      )
                      .map((c) => (
                        <option key={c.id} value={c.id}>
                          {c.name} ({c.connector_type})
                        </option>
                      ))}
                  </select>
                </div>

                <div>
                  <label className="block text-[11px] font-medium text-[#464646] mb-1">
                    Source Entity (Table / File / Endpoint)
                  </label>
                  <div className="flex gap-2">
                    <select
                      value={spec.source_entity}
                      onChange={(e) =>
                        setSpec({ ...spec, source_entity: e.target.value, column_mappings: [] })
                      }
                      className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs font-mono"
                    >
                      {entities.map((ent) => (
                        <option key={ent} value={ent}>
                          {ent}
                        </option>
                      ))}
                      {!entities.includes(spec.source_entity) && spec.source_entity && (
                        <option value={spec.source_entity}>{spec.source_entity}</option>
                      )}
                    </select>
                    {entitiesLoading && (
                      <Loader2 className="h-4 w-4 animate-spin self-center text-[#D04A02]" />
                    )}
                  </div>
                </div>
              </div>

              <div className="rounded border border-[#E0E0E0] bg-[#FAFAFA] p-3 space-y-2.5">
                <div className="text-[11px] font-bold uppercase tracking-wider text-[#1A1A1A]">
                  Target
                </div>
                <div>
                  <label className="block text-[11px] font-medium text-[#464646] mb-1">
                    Target Connection
                  </label>
                  <select
                    value={spec.target_connection_id}
                    onChange={(e) => setSpec({ ...spec, target_connection_id: e.target.value })}
                    className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs"
                  >
                    {connections
                      .filter((c) =>
                        ["sqlite", "postgres", "file_lake"].includes(c.connector_type)
                      )
                      .map((c) => (
                        <option key={c.id} value={c.id}>
                          {c.name} ({c.connector_type})
                        </option>
                      ))}
                  </select>
                </div>

                <div className="grid grid-cols-2 gap-2.5">
                  <div>
                    <label className="block text-[11px] font-medium text-[#464646] mb-1">
                      Target Entity / Table
                    </label>
                    <input
                      value={spec.target_entity}
                      onChange={(e) => setSpec({ ...spec, target_entity: e.target.value })}
                      className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs font-mono"
                    />
                  </div>
                  <div>
                    <label className="block text-[11px] font-medium text-[#464646] mb-1">
                      Write Mode
                    </label>
                    <select
                      value={spec.write_mode}
                      onChange={(e) =>
                        setSpec({ ...spec, write_mode: e.target.value as WriteMode })
                      }
                      className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs"
                    >
                      <option value="overwrite">Overwrite</option>
                      <option value="append">Append</option>
                      <option value="upsert">Upsert (PK Merge)</option>
                    </select>
                  </div>
                </div>

                {spec.write_mode === "upsert" && (
                  <div>
                    <label className="block text-[11px] font-medium text-[#464646] mb-1">
                      Primary Key Column(s) (comma-separated)
                    </label>
                    <input
                      value={spec.primary_keys.join(", ")}
                      onChange={(e) =>
                        setSpec({
                          ...spec,
                          primary_keys: e.target.value
                            .split(",")
                            .map((s) => s.trim())
                            .filter(Boolean),
                        })
                      }
                      placeholder="product_id"
                      className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs font-mono"
                    />
                  </div>
                )}
              </div>
            </div>
          </div>
        )}

        {step === 2 && (
          <div className="space-y-3">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <p className="text-xs text-[#666666]">
                Vectorized PyArrow column pruning, renaming, casting, and evolved default values.
              </p>
              <div className="flex items-center gap-2">
                <button
                  onClick={() => loadSchemaIntoMappings(true)}
                  className="inline-flex items-center gap-1 rounded border border-[#CCCCCC] px-2.5 py-1 text-[11px] font-medium text-[#2D2D2D] hover:bg-[#F5F5F5]"
                >
                  <RotateCcw className="h-3 w-3" /> Rediscover
                </button>
                <button
                  onClick={addVirtualColumn}
                  className="inline-flex items-center gap-1 rounded border border-[#F0B999] bg-[#FDF3EE] px-2.5 py-1 text-[11px] font-medium text-[#A83800] hover:bg-[#FBE6DA]"
                >
                  <Plus className="h-3 w-3" /> Add Evolved Column
                </button>
              </div>
            </div>

            {schemaLoading ? (
              <div className="flex items-center gap-2 py-6 text-xs text-[#666666]">
                <Loader2 className="h-4 w-4 animate-spin text-[#D04A02]" /> Inspecting schema...
              </div>
            ) : (
              <div className="overflow-x-auto rounded border border-[#E0E0E0] max-h-80">
                <table className="min-w-full divide-y divide-[#E0E0E0] text-xs">
                  <thead className="bg-[#F7F7F7] text-[#464646] sticky top-0">
                    <tr>
                      <th className="px-2.5 py-1.5 text-left font-semibold">Use</th>
                      <th className="px-2.5 py-1.5 text-left font-semibold">Source Column</th>
                      <th className="px-2.5 py-1.5 text-left font-semibold">Target Column</th>
                      <th className="px-2.5 py-1.5 text-left font-semibold">Arrow Type</th>
                      <th className="px-2.5 py-1.5 text-left font-semibold">Default Value</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-[#EFEFEF] bg-white">
                    {spec.column_mappings.map((m, idx) => (
                      <tr key={`${m.source_column}-${idx}`} className={!m.selected ? "opacity-45" : ""}>
                        <td className="px-2.5 py-1">
                          <input
                            type="checkbox"
                            checked={m.selected}
                            onChange={(e) => updateMapping(idx, { selected: e.target.checked })}
                            className="h-3.5 w-3.5 accent-[#D04A02]"
                          />
                        </td>
                        <td className="px-2.5 py-1 font-mono">
                          <input
                            value={m.source_column}
                            onChange={(e) => updateMapping(idx, { source_column: e.target.value })}
                            className="w-full rounded border border-[#DCDCDC] px-2 py-1 text-[11px] font-mono"
                          />
                        </td>
                        <td className="px-2.5 py-1 font-mono">
                          <input
                            value={m.target_column}
                            onChange={(e) => updateMapping(idx, { target_column: e.target.value })}
                            className="w-full rounded border border-[#DCDCDC] px-2 py-1 text-[11px] font-mono"
                          />
                        </td>
                        <td className="px-2.5 py-1">
                          <select
                            value={m.target_type}
                            onChange={(e) =>
                              updateMapping(idx, { target_type: e.target.value as CanonicalType })
                            }
                            className="rounded border border-[#DCDCDC] bg-white px-2 py-1 text-[11px] font-mono"
                          >
                            {CANONICAL_TYPES.map((t) => (
                              <option key={t} value={t}>
                                {t}
                              </option>
                            ))}
                          </select>
                        </td>
                        <td className="px-2.5 py-1">
                          <input
                            value={m.default_value == null ? "" : String(m.default_value)}
                            onChange={(e) =>
                              updateMapping(idx, {
                                default_value: e.target.value === "" ? null : e.target.value,
                              })
                            }
                            placeholder="Optional fallback"
                            className="w-full rounded border border-[#DCDCDC] px-2 py-1 text-[11px]"
                          />
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </div>
        )}

        {step === 3 && (
          <div className="space-y-3">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex items-center gap-2">
                <span
                  className={`rounded border px-2 py-0.5 text-[11px] font-medium ${
                    supportsPushdown
                      ? "border-emerald-200 bg-emerald-50 text-emerald-800"
                      : "border-[#F0B999] bg-[#FDF3EE] text-[#A83800]"
                  }`}
                >
                  {supportsPushdown
                    ? "SQL Predicate Pushdown Active"
                    : "In-Flight PyArrow Filter Active"}
                </span>
              </div>
              <button
                onClick={addFilter}
                className="inline-flex items-center gap-1 rounded bg-[#D04A02] px-2.5 py-1 text-[11px] font-medium text-white hover:bg-[#B23E02]"
              >
                <Plus className="h-3 w-3" /> Add Filter
              </button>
            </div>

            <div className="flex flex-wrap items-center gap-1.5 rounded bg-[#F7F7F7] px-3 py-2">
              <span className="text-[11px] font-medium text-[#666666]">Presets:</span>
              <button
                type="button"
                onClick={() => applyFilterPreset("electronics")}
                className="rounded border border-[#D4D4D4] bg-white px-2 py-0.5 text-[11px] text-[#2D2D2D] hover:border-[#D04A02]"
              >
                Active Electronics ≥ $25
              </button>
              <button
                type="button"
                onClick={() => applyFilterPreset("apparel")}
                className="rounded border border-[#D4D4D4] bg-white px-2 py-0.5 text-[11px] text-[#2D2D2D] hover:border-[#D04A02]"
              >
                Top Apparel &amp; Sports
              </button>
              <button
                type="button"
                onClick={() => applyFilterPreset("low_stock")}
                className="rounded border border-[#D4D4D4] bg-white px-2 py-0.5 text-[11px] text-[#2D2D2D] hover:border-[#D04A02]"
              >
                Low Stock (&lt; 50)
              </button>
              {spec.filters.length > 0 && (
                <button
                  type="button"
                  onClick={() => setSpec({ ...spec, filters: [] })}
                  className="ml-auto text-[11px] text-[#E0301E] hover:underline"
                >
                  Clear All
                </button>
              )}
            </div>

            {spec.filters.length === 0 ? (
              <div className="rounded border border-dashed border-[#CCCCCC] p-6 text-center text-xs text-[#666666]">
                No filters configured — all source records will stream through.
              </div>
            ) : (
              <div className="space-y-2">
                {spec.filters.map((rule, idx) => (
                  <div
                    key={idx}
                    className="grid grid-cols-1 gap-2 rounded border border-[#E0E0E0] bg-[#FAFAFA] p-2 sm:grid-cols-12 items-center"
                  >
                    <div className="sm:col-span-4">
                      <select
                        value={rule.column}
                        onChange={(e) => updateFilter(idx, { column: e.target.value })}
                        className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs font-mono"
                      >
                        {(discoveredSchema.length > 0
                          ? discoveredSchema.map((c) => c.name)
                          : spec.column_mappings.map((m) => m.source_column)
                        ).map((colName) => (
                          <option key={colName} value={colName}>
                            {colName}
                          </option>
                        ))}
                      </select>
                    </div>
                    <div className="sm:col-span-3">
                      <select
                        value={rule.operator}
                        onChange={(e) =>
                          updateFilter(idx, { operator: e.target.value as FilterOperator })
                        }
                        className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs font-mono"
                      >
                        {FILTER_OPERATORS.map((op) => (
                          <option key={op.value} value={op.value}>
                            {op.label}
                          </option>
                        ))}
                      </select>
                    </div>
                    <div className="sm:col-span-4">
                      <input
                        value={Array.isArray(rule.value) ? rule.value.join(",") : String(rule.value)}
                        onChange={(e) => updateFilter(idx, { value: e.target.value })}
                        placeholder={
                          rule.operator === "in" || rule.operator === "not_in"
                            ? "e.g. Electronics,Books"
                            : "Value..."
                        }
                        className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs"
                      />
                    </div>
                    <div className="sm:col-span-1 text-right">
                      <button
                        onClick={() => removeFilter(idx)}
                        className="rounded p-1 text-[#888888] hover:bg-[#FEF2F1] hover:text-[#E0301E]"
                      >
                        <Trash2 className="h-3.5 w-3.5" />
                      </button>
                    </div>
                  </div>
                ))}
              </div>
            )}
          </div>
        )}

        {step === 4 && (
          <div className="space-y-4">
            <div className="grid grid-cols-1 gap-3 md:grid-cols-2">
              <div className="rounded border border-[#E0E0E0] p-3 space-y-1.5">
                <div className="flex items-center justify-between">
                  <label className="text-[11px] font-semibold text-[#1A1A1A]">
                    Chunk Batch Size (rows/batch)
                  </label>
                  <span className="font-mono text-xs font-bold tabular-nums text-[#D04A02]">
                    {spec.volume_controls.batch_size.toLocaleString()}
                  </span>
                </div>
                <input
                  type="range"
                  min={50}
                  max={50000}
                  step={50}
                  value={spec.volume_controls.batch_size}
                  onChange={(e) =>
                    setSpec({
                      ...spec,
                      volume_controls: {
                        ...spec.volume_controls,
                        batch_size: Number(e.target.value),
                      },
                    })
                  }
                  className="w-full accent-[#D04A02]"
                />
                <input
                  type="number"
                  min={1}
                  max={500000}
                  value={spec.volume_controls.batch_size}
                  onChange={(e) =>
                    setSpec({
                      ...spec,
                      volume_controls: {
                        ...spec.volume_controls,
                        batch_size: Math.max(1, Number(e.target.value) || 500),
                      },
                    })
                  }
                  className="w-full rounded border border-[#CCCCCC] px-2.5 py-1 text-xs font-mono"
                />
              </div>

              <div className="rounded border border-[#E0E0E0] p-3 space-y-1.5">
                <label className="block text-[11px] font-semibold text-[#1A1A1A]">
                  Max Rows Limit (Optional Sampling Cap)
                </label>
                <p className="text-[11px] text-[#666666]">
                  Cap rows for dry-run validation before running full backfill.
                </p>
                <input
                  type="number"
                  min={1}
                  value={spec.volume_controls.max_rows_limit ?? ""}
                  onChange={(e) =>
                    setSpec({
                      ...spec,
                      volume_controls: {
                        ...spec.volume_controls,
                        max_rows_limit: e.target.value ? Number(e.target.value) : null,
                      },
                    })
                  }
                  placeholder="Unlimited (full dataset)"
                  className="w-full rounded border border-[#CCCCCC] px-2.5 py-1.5 text-xs font-mono"
                />
              </div>

              <div className="rounded border border-[#E0E0E0] p-3 space-y-1.5">
                <label className="block text-[11px] font-semibold text-[#1A1A1A]">
                  Rate Limit (rows/sec backpressure)
                </label>
                <p className="text-[11px] text-[#666666]">
                  Monotonic throttle protecting production source DB CPU/IOPS.
                </p>
                <input
                  type="number"
                  min={1}
                  value={spec.volume_controls.rate_limit_rows_per_sec ?? ""}
                  onChange={(e) =>
                    setSpec({
                      ...spec,
                      volume_controls: {
                        ...spec.volume_controls,
                        rate_limit_rows_per_sec: e.target.value ? Number(e.target.value) : null,
                      },
                    })
                  }
                  placeholder="Unthrottled"
                  className="w-full rounded border border-[#CCCCCC] px-2.5 py-1.5 text-xs font-mono"
                />
              </div>

              <div className="rounded border border-[#E0E0E0] p-3 space-y-1.5">
                <label className="block text-[11px] font-semibold text-[#1A1A1A]">
                  Incremental Watermark Column
                </label>
                <select
                  value={spec.volume_controls.incremental_column || ""}
                  onChange={(e) =>
                    setSpec({
                      ...spec,
                      volume_controls: {
                        ...spec.volume_controls,
                        incremental_column: e.target.value || null,
                      },
                    })
                  }
                  className="w-full rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-xs font-mono"
                >
                  <option value="">None (Full Snapshot)</option>
                  {discoveredSchema.map((c) => (
                    <option key={c.name} value={c.name}>
                      {c.name} ({c.canonical_type})
                    </option>
                  ))}
                </select>
                {watermark?.last_value && (
                  <div className="flex items-center justify-between rounded bg-[#FDF3EE] px-2 py-1 text-[11px] text-[#A83800] font-mono">
                    <span>Saved WM: {watermark.last_value}</span>
                    <button
                      type="button"
                      onClick={async () => {
                        if (editingPipelineId) {
                          try {
                            await apiClient.resetWatermark(editingPipelineId);
                            setWatermark(null);
                          } catch (err) {
                            setActionError(
                              err instanceof Error ? err.message : "Failed to reset watermark."
                            );
                          }
                        }
                      }}
                      className="text-[#E0301E] hover:underline"
                    >
                      Reset
                    </button>
                  </div>
                )}
              </div>
            </div>

            <div className="rounded border border-[#E0E0E0] p-3 space-y-1.5">
              <div className="flex items-center gap-1.5 text-[11px] font-semibold text-[#1A1A1A]">
                <Sliders className="h-3.5 w-3.5 text-[#D04A02]" /> Hive Partition Output Columns
              </div>
              <div className="flex flex-wrap gap-1.5 pt-1">
                {targetColNames.map((col) => {
                  const selected = spec.volume_controls.partition_by.includes(col);
                  return (
                    <button
                      key={col}
                      type="button"
                      onClick={() => togglePartitionCol(col)}
                      className={`rounded border px-2 py-0.5 text-[11px] font-mono transition ${
                        selected
                          ? "border-[#D04A02] bg-[#D04A02] text-white"
                          : "border-[#D4D4D4] bg-[#FAFAFA] text-[#464646] hover:bg-[#EFEFEF]"
                      }`}
                    >
                      {col}
                    </button>
                  );
                })}
              </div>
            </div>
          </div>
        )}

        {step === 5 && (
          <div className="space-y-3">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="text-xs text-[#464646]">
                <span className="font-semibold text-[#1A1A1A]">
                  {sourceConn?.name || "?"} ({spec.source_entity})
                </span>{" "}
                →{" "}
                <span className="font-semibold text-[#1A1A1A]">
                  {targetConn?.name || "?"} ({spec.target_entity})
                </span>{" "}
                <span className="ml-2 inline-flex items-center gap-1 rounded border border-[#D4D4D4] bg-[#F7F7F7] px-1.5 py-0.5 font-mono text-[10px] uppercase">
                  <Cloud className="h-3 w-3 text-[#D04A02]" /> {spec.environment} • {spec.write_mode}
                </span>
              </div>
              <button
                onClick={runLivePreview}
                disabled={previewLoading}
                className="inline-flex items-center gap-1.5 rounded bg-[#2D2D2D] px-3 py-1.5 text-xs font-medium text-white hover:bg-[#1A1A1A] disabled:opacity-60"
              >
                {previewLoading ? (
                  <Loader2 className="h-3.5 w-3.5 animate-spin" />
                ) : (
                  <Eye className="h-3.5 w-3.5" />
                )}
                Preview 100 Rows
              </button>
            </div>

            {previewError && (
              <div className="rounded border border-[#F3B8B2] bg-[#FEF2F1] px-3 py-1.5 text-xs text-[#9E1C10]">
                {previewError}
              </div>
            )}

            {preview && (
              <div className="space-y-2">
                <div className="flex flex-wrap items-center justify-between gap-2 text-[11px]">
                  <span className="font-semibold text-[#1A1A1A]">
                    Sampled {preview.total_sampled} transformed row(s)
                  </span>
                  <span
                    className={`rounded border px-2 py-0.5 font-mono ${
                      preview.pushdown_used
                        ? "border-emerald-200 bg-emerald-50 text-emerald-800"
                        : "border-[#F0B999] bg-[#FDF3EE] text-[#A83800]"
                    }`}
                  >
                    {preview.pushdown_used ? "SQL Pushdown Used" : "In-Flight PyArrow Filter"}
                  </span>
                </div>

                {preview.pushdown_sql && (
                  <pre className="overflow-x-auto rounded bg-[#1A1A1A] px-3 py-2 font-mono text-[11px] text-[#FFB600]">
                    {preview.pushdown_sql}
                  </pre>
                )}

                <div className="overflow-x-auto rounded border border-[#E0E0E0] max-h-64">
                  <table className="min-w-full divide-y divide-[#E0E0E0] text-xs">
                    <thead className="bg-[#F7F7F7] sticky top-0">
                      <tr>
                        {preview.columns.map((c) => (
                          <th
                            key={c.name}
                            className="px-2.5 py-1.5 text-left font-semibold text-[#1A1A1A] whitespace-nowrap"
                          >
                            <div>{c.name}</div>
                            <div className="font-mono text-[10px] font-normal text-[#D04A02]">
                              {c.arrow_type}
                            </div>
                          </th>
                        ))}
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-[#EFEFEF] bg-white">
                      {preview.rows.map((row, rIdx) => (
                        <tr key={rIdx} className="hover:bg-[#FAFAFA]">
                          {preview.columns.map((c) => (
                            <td
                              key={c.name}
                              className="px-2.5 py-1 font-mono text-[11px] text-[#2D2D2D] whitespace-nowrap max-w-xs truncate"
                            >
                              {row[c.name] === null || row[c.name] === undefined ? (
                                <span className="text-[#AAAAAA]">null</span>
                              ) : (
                                String(row[c.name])
                              )}
                            </td>
                          ))}
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
            )}

            <div className="flex flex-wrap items-center justify-end gap-2 border-t border-[#EFEFEF] pt-3">
              <button
                onClick={savePipelineOnly}
                disabled={saving || launching}
                className="inline-flex items-center gap-1.5 rounded border border-[#CCCCCC] bg-white px-3.5 py-1.5 text-xs font-medium text-[#2D2D2D] hover:bg-[#F5F5F5]"
              >
                {saving ? (
                  <Loader2 className="h-3.5 w-3.5 animate-spin" />
                ) : (
                  <Save className="h-3.5 w-3.5" />
                )}
                Save Pipeline
              </button>
              <button
                onClick={handleSaveAndLaunch}
                disabled={saving || launching}
                className="inline-flex items-center gap-1.5 rounded bg-[#D04A02] px-4 py-1.5 text-xs font-semibold text-white hover:bg-[#B23E02]"
              >
                {launching ? (
                  <Loader2 className="h-3.5 w-3.5 animate-spin" />
                ) : (
                  <Play className="h-3.5 w-3.5" />
                )}
                Save &amp; Launch Ingestion
              </button>
            </div>
          </div>
        )}

        {/* Compact Wizard Footer */}
        <div className="flex items-center justify-between border-t border-[#EFEFEF] pt-3">
          <button
            type="button"
            disabled={step === 1}
            onClick={() => setStep((s) => Math.max(1, s - 1))}
            className="rounded border border-[#CCCCCC] px-3 py-1.5 text-xs font-medium text-[#2D2D2D] hover:bg-[#F5F5F5] disabled:opacity-40"
          >
            Previous
          </button>
          <button
            type="button"
            disabled={step === 5}
            onClick={() => setStep((s) => Math.min(5, s + 1))}
            className="inline-flex items-center gap-1 rounded bg-[#1A1A1A] px-3.5 py-1.5 text-xs font-medium text-white hover:bg-[#2D2D2D] disabled:opacity-40"
          >
            Next <ArrowRight className="h-3.5 w-3.5" />
          </button>
        </div>
      </div>
    </div>
  );
};
