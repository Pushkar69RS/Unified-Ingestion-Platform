import type {
  ColumnMetadata,
  Connection,
  ConnectionCreate,
  ConnectionTestResult,
  ConnectorTypes,
  Pipeline,
  PipelineRun,
  PipelineSpec,
  PreviewResponse,
  WatermarkState,
} from "../types/pipeline";

const API_BASE =
  (import.meta as unknown as { env?: Record<string, string> }).env?.VITE_API_BASE ||
  "/api";

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const resp = await fetch(`${API_BASE}${path}`, {
    headers: {
      "Content-Type": "application/json",
      ...(init?.headers || {}),
    },
    ...init,
  });

  if (!resp.ok) {
    let detail = `${resp.status} ${resp.statusText}`;
    try {
      const body = await resp.json();
      if (body?.detail) {
        detail = typeof body.detail === "string" ? body.detail : JSON.stringify(body.detail);
      }
    } catch {
      // keep status text
    }
    throw new Error(detail);
  }

  if (resp.status === 204) {
    return undefined as T;
  }
  return (await resp.json()) as T;
}

export const apiClient = {
  health: () => request<{ status: string; engine: string }>("/health"),

  // Connections
  listConnectorTypes: () => request<ConnectorTypes>("/connections/types"),
  listConnections: () => request<Connection[]>("/connections"),
  createConnection: (payload: ConnectionCreate) =>
    request<Connection>("/connections", {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  updateConnection: (id: string, payload: Partial<ConnectionCreate>) =>
    request<Connection>(`/connections/${id}`, {
      method: "PUT",
      body: JSON.stringify(payload),
    }),
  deleteConnection: (id: string) =>
    request<void>(`/connections/${id}`, { method: "DELETE" }),
  testConnection: (id: string) =>
    request<ConnectionTestResult>(`/connections/${id}/test`, { method: "POST" }),
  testInlineConnection: (payload: ConnectionCreate) =>
    request<ConnectionTestResult>("/connections/test-inline", {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  discoverEntities: (id: string) =>
    request<string[]>(`/connections/${id}/entities`),
  discoverSchema: (id: string, entity: string) =>
    request<ColumnMetadata[]>(
      `/connections/${id}/schema?entity=${encodeURIComponent(entity)}`
    ),

  // Pipelines
  listPipelines: () => request<Pipeline[]>("/pipelines"),
  getPipeline: (id: string) => request<Pipeline>(`/pipelines/${id}`),
  createPipeline: (payload: PipelineSpec) =>
    request<Pipeline>("/pipelines", {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  updatePipeline: (id: string, payload: Partial<PipelineSpec>) =>
    request<Pipeline>(`/pipelines/${id}`, {
      method: "PUT",
      body: JSON.stringify(payload),
    }),
  deletePipeline: (id: string) =>
    request<void>(`/pipelines/${id}`, { method: "DELETE" }),
  previewPipeline: (spec: PipelineSpec, limit = 100) =>
    request<PreviewResponse>("/pipelines/preview", {
      method: "POST",
      body: JSON.stringify({ spec, limit }),
    }),
  runPipeline: (id: string) =>
    request<PipelineRun>(`/pipelines/${id}/run`, { method: "POST" }),
  getWatermark: (id: string) =>
    request<WatermarkState>(`/pipelines/${id}/watermark`),
  resetWatermark: (id: string) =>
    request<void>(`/pipelines/${id}/watermark`, { method: "DELETE" }),

  // Runs
  listRuns: (limit = 50) => request<PipelineRun[]>(`/runs?limit=${limit}`),
  getRun: (runId: string) => request<PipelineRun>(`/runs/${runId}`),
};
