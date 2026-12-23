import React, { useCallback, useEffect, useState } from "react";
import { Activity, Cable, Layers, Workflow, X } from "lucide-react";
import { apiClient } from "./api/client";
import { ConnectionManager } from "./components/ConnectionManager";
import { PipelineWizard } from "./components/PipelineWizard";
import { RunMonitor } from "./components/RunMonitor";
import type { Connection, Pipeline } from "./types/pipeline";

type Tab = "connections" | "builder" | "monitor";

export function App() {
  const [activeTab, setActiveTab] = useState<Tab>("builder");
  const [connections, setConnections] = useState<Connection[]>([]);
  const [pipelines, setPipelines] = useState<Pipeline[]>([]);
  const [activeRunId, setActiveRunId] = useState<string | null>(null);
  const [globalError, setGlobalError] = useState<string | null>(null);
  const [backendStatus, setBackendStatus] = useState<"checking" | "online" | "offline">(
    "checking"
  );

  const loadData = useCallback(async () => {
    try {
      await apiClient.health();
      setBackendStatus("online");
      const [conns, pipes] = await Promise.all([
        apiClient.listConnections(),
        apiClient.listPipelines(),
      ]);
      setConnections(conns);
      setPipelines(pipes);
      setGlobalError(null);
    } catch {
      setBackendStatus("offline");
    }
  }, []);

  useEffect(() => {
    loadData();
  }, [loadData]);

  const handleLaunchFromMonitor = async (pipelineId: string) => {
    try {
      setGlobalError(null);
      const run = await apiClient.runPipeline(pipelineId);
      setActiveRunId(run.id);
      setActiveTab("monitor");
    } catch (err) {
      setGlobalError(err instanceof Error ? err.message : "Failed to launch pipeline run.");
    }
  };

  return (
    <div className="min-h-screen bg-[#F4F4F4] text-[#1A1A1A]">
      {/* Sleek PwC Charcoal Header with Signature Tangerine Accent */}
      <header className="border-b-2 border-[#D04A02] bg-[#1A1A1A] text-white">
        <div className="mx-auto flex max-w-7xl items-center justify-between gap-4 px-5 py-2.5">
          <div className="flex items-center gap-2.5">
            <div className="flex h-7 w-7 items-center justify-center rounded bg-[#D04A02] text-white">
              <Layers className="h-4 w-4" />
            </div>
            <div className="flex items-baseline gap-2.5">
              <h1 className="text-sm font-semibold tracking-tight text-neutral-100">
                Data Ingestion Workbench
              </h1>
              <span className="hidden text-[11px] text-neutral-400 md:inline">
                PyArrow Streaming • Local / AWS / Azure
              </span>
            </div>
          </div>

          <div className="flex items-center gap-2">
            <span
              className={`inline-flex items-center gap-1.5 rounded px-2 py-0.5 text-[11px] font-medium ${
                backendStatus === "online"
                  ? "bg-emerald-950/80 text-emerald-300 border border-emerald-700/60"
                  : backendStatus === "offline"
                  ? "bg-[#3A1614] text-[#F9A8A0] border border-[#E0301E]/50"
                  : "bg-[#2D2D2D] text-neutral-300"
              }`}
            >
              <span
                className={`h-1.5 w-1.5 rounded-full ${
                  backendStatus === "online"
                    ? "bg-emerald-400"
                    : backendStatus === "offline"
                    ? "bg-[#E0301E]"
                    : "bg-neutral-400"
                }`}
              />
              {backendStatus === "online"
                ? "Engine Online"
                : backendStatus === "offline"
                ? "Engine Offline"
                : "Connecting"}
            </span>
          </div>
        </div>

        {/* Compact Navigation Tabs */}
        <nav className="mx-auto flex max-w-7xl gap-1 border-t border-[#2D2D2D] px-5">
          <button
            onClick={() => setActiveTab("connections")}
            className={`inline-flex items-center gap-1.5 border-b-2 px-3 py-2 text-xs font-medium transition ${
              activeTab === "connections"
                ? "border-[#D04A02] text-white"
                : "border-transparent text-neutral-400 hover:text-neutral-200"
            }`}
          >
            <Cable className="h-3.5 w-3.5" />
            Connections
            <span className="rounded bg-[#2D2D2D] px-1.5 py-0.2 text-[10px] tabular-nums text-neutral-300">
              {connections.length}
            </span>
          </button>
          <button
            onClick={() => setActiveTab("builder")}
            className={`inline-flex items-center gap-1.5 border-b-2 px-3 py-2 text-xs font-medium transition ${
              activeTab === "builder"
                ? "border-[#D04A02] text-white"
                : "border-transparent text-neutral-400 hover:text-neutral-200"
            }`}
          >
            <Workflow className="h-3.5 w-3.5" />
            Pipeline Builder
            <span className="rounded bg-[#2D2D2D] px-1.5 py-0.2 text-[10px] tabular-nums text-neutral-300">
              {pipelines.length}
            </span>
          </button>
          <button
            onClick={() => setActiveTab("monitor")}
            className={`inline-flex items-center gap-1.5 border-b-2 px-3 py-2 text-xs font-medium transition ${
              activeTab === "monitor"
                ? "border-[#D04A02] text-white"
                : "border-transparent text-neutral-400 hover:text-neutral-200"
            }`}
          >
            <Activity className="h-3.5 w-3.5" />
            Run Monitor
          </button>
        </nav>
      </header>

      {/* Main Content */}
      <main className="mx-auto max-w-7xl px-5 py-4 space-y-3">
        {backendStatus === "offline" && (
          <div className="rounded-md border border-[#F3B8B2] bg-[#FEF2F1] px-3.5 py-2 text-xs text-[#9E1C10]">
            Cannot reach FastAPI backend at <code className="font-mono">/api</code>. Start it with{" "}
            <code className="font-mono">.\.venv\Scripts\uvicorn.exe app.main:app --reload</code>{" "}
            inside <code className="font-mono">backend/</code>.
          </div>
        )}

        {globalError && (
          <div className="flex items-center justify-between rounded-md border border-[#F3B8B2] bg-[#FEF2F1] px-3.5 py-2 text-xs text-[#9E1C10]">
            <span>{globalError}</span>
            <button onClick={() => setGlobalError(null)} className="text-[#9E1C10] hover:opacity-75">
              <X className="h-3.5 w-3.5" />
            </button>
          </div>
        )}

        {activeTab === "connections" && (
          <ConnectionManager connections={connections} onRefresh={loadData} />
        )}

        {activeTab === "builder" && (
          <PipelineWizard
            connections={connections}
            pipelines={pipelines}
            onRefreshPipelines={loadData}
            onLaunchedRun={(runId) => {
              setActiveRunId(runId);
              setActiveTab("monitor");
            }}
          />
        )}

        {activeTab === "monitor" && (
          <RunMonitor
            activeRunId={activeRunId}
            pipelines={pipelines}
            onSelectRun={setActiveRunId}
            onLaunchPipeline={handleLaunchFromMonitor}
          />
        )}
      </main>
    </div>
  );
}

export default App;
