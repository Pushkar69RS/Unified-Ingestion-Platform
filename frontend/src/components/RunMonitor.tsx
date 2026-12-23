import React, { useEffect, useState } from "react";
import {
  Activity,
  CheckCircle2,
  Clock,
  Gauge,
  Layers,
  Loader2,
  Play,
  RefreshCw,
  Terminal,
  XCircle,
} from "lucide-react";
import { apiClient } from "../api/client";
import type { Pipeline, PipelineRun } from "../types/pipeline";

interface Props {
  activeRunId: string | null;
  pipelines: Pipeline[];
  onSelectRun: (runId: string) => void;
  onLaunchPipeline: (pipelineId: string) => Promise<void>;
}

const STATUS_STYLE: Record<string, string> = {
  pending: "bg-[#F2F2F2] text-[#464646] border-[#D4D4D4]",
  running: "bg-[#FDF3EE] text-[#A83800] border-[#F0B999]",
  completed: "bg-emerald-50 text-emerald-800 border-emerald-200",
  failed: "bg-[#FEF2F1] text-[#9E1C10] border-[#F3B8B2]",
  cancelled: "bg-[#FFF7E6] text-[#9A5B00] border-[#F3D19E]",
};

export const RunMonitor: React.FC<Props> = ({
  activeRunId,
  pipelines,
  onSelectRun,
  onLaunchPipeline,
}) => {
  const [runs, setRuns] = useState<PipelineRun[]>([]);
  const [selectedRun, setSelectedRun] = useState<PipelineRun | null>(null);
  const [loading, setLoading] = useState(false);
  const [errorMsg, setErrorMsg] = useState<string | null>(null);

  const fetchRuns = async () => {
    try {
      const list = await apiClient.listRuns(30);
      setRuns(list);
      if (list.length === 0) {
        setSelectedRun(null);
        return;
      }
      const preferredId =
        activeRunId && list.some((r) => r.id === activeRunId)
          ? activeRunId
          : selectedRun?.id && list.some((r) => r.id === selectedRun.id)
          ? selectedRun.id
          : list[0].id;
      const detail = await apiClient.getRun(preferredId);
      setSelectedRun(detail);
    } catch {
      // ignore transient poll errors
    }
  };

  useEffect(() => {
    setLoading(true);
    fetchRuns().finally(() => setLoading(false));
  }, [activeRunId]);

  useEffect(() => {
    const isRunning =
      selectedRun?.status === "pending" ||
      selectedRun?.status === "running" ||
      runs.some((r) => r.status === "pending" || r.status === "running");

    if (!isRunning) return;
    const timer = setInterval(() => {
      fetchRuns();
    }, 750);
    return () => clearInterval(timer);
  }, [selectedRun?.status, selectedRun?.id, runs.length]);

  const handleSelect = async (runId: string) => {
    setErrorMsg(null);
    onSelectRun(runId);
    try {
      const detail = await apiClient.getRun(runId);
      setSelectedRun(detail);
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : "Failed to load run details.");
    }
  };

  return (
    <div className="space-y-4">
      {/* Compact Header + Quick Launch */}
      <div className="flex flex-wrap items-center justify-between gap-3 rounded-md border border-[#E0E0E0] bg-white px-4 py-3">
        <div>
          <h2 className="text-sm font-semibold text-[#1A1A1A]">Execution &amp; Telemetry Monitor</h2>
          <p className="text-[11px] text-[#666666]">
            PyArrow chunk throughput, backpressure throttling, and persisted incremental watermarks
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          {pipelines.slice(0, 3).map((p) => (
            <button
              key={p.id}
              onClick={() => onLaunchPipeline(p.id)}
              className="inline-flex items-center gap-1 rounded bg-[#D04A02] px-2.5 py-1.5 text-[11px] font-medium text-white hover:bg-[#B23E02]"
            >
              <Play className="h-3 w-3" /> {p.name}
            </button>
          ))}
          <button
            onClick={fetchRuns}
            className="inline-flex items-center gap-1 rounded border border-[#CCCCCC] bg-white px-2.5 py-1.5 text-[11px] font-medium text-[#2D2D2D] hover:bg-[#F5F5F5]"
          >
            <RefreshCw className="h-3 w-3" /> Refresh
          </button>
        </div>
      </div>

      {errorMsg && (
        <div className="rounded border border-[#F3B8B2] bg-[#FEF2F1] px-3 py-2 text-xs text-[#9E1C10]">
          {errorMsg}
        </div>
      )}

      {loading && runs.length === 0 ? (
        <div className="flex items-center gap-2 rounded-md border border-[#E0E0E0] bg-white p-6 text-xs text-[#666666]">
          <Loader2 className="h-4 w-4 animate-spin" /> Loading execution telemetry...
        </div>
      ) : runs.length === 0 ? (
        <div className="rounded-md border border-dashed border-[#CCCCCC] bg-white p-8 text-center">
          <Activity className="mx-auto h-6 w-6 text-[#888888]" />
          <h3 className="mt-2 text-xs font-semibold text-[#1A1A1A]">No pipeline runs recorded</h3>
          <p className="mt-1 text-[11px] text-[#666666]">
            Save and launch a pipeline from the Pipeline Builder to monitor live streaming metrics.
          </p>
        </div>
      ) : (
        <div className="grid grid-cols-1 gap-4 lg:grid-cols-12">
          {/* Recent Runs List */}
          <div className="lg:col-span-4 rounded-md border border-[#E0E0E0] bg-white overflow-hidden">
            <div className="border-b border-[#E0E0E0] bg-[#F7F7F7] px-3 py-2 text-[11px] font-semibold uppercase tracking-wider text-[#464646]">
              Recent Runs ({runs.length})
            </div>
            <div className="divide-y divide-[#EFEFEF] max-h-[470px] overflow-y-auto">
              {runs.map((run) => {
                const isSelected = selectedRun?.id === run.id;
                return (
                  <button
                    key={run.id}
                    onClick={() => handleSelect(run.id)}
                    className={`w-full text-left px-3 py-2.5 transition hover:bg-[#FAFAFA] ${
                      isSelected ? "bg-[#FDF3EE] border-l-3 border-l-[#D04A02]" : ""
                    }`}
                  >
                    <div className="flex items-center justify-between gap-2">
                      <span className="truncate text-xs font-semibold text-[#1A1A1A]">
                        {run.pipeline_name}
                      </span>
                      <span
                        className={`shrink-0 rounded border px-1.5 py-0 text-[10px] font-semibold uppercase ${
                          STATUS_STYLE[run.status] || STATUS_STYLE.pending
                        }`}
                      >
                        {run.status}
                      </span>
                    </div>
                    <div className="mt-1 flex items-center justify-between text-[11px] text-[#666666] font-mono tabular-nums">
                      <span>{run.rows_written.toLocaleString()} rows</span>
                      <span>{run.throughput_rows_per_sec.toFixed(0)} r/s</span>
                    </div>
                  </button>
                );
              })}
            </div>
          </div>

          {/* Selected Run Details */}
          {selectedRun && (
            <div className="lg:col-span-8 space-y-3">
              {/* Progress Banner */}
              <div className="rounded-md border border-[#E0E0E0] bg-white p-4">
                <div className="flex flex-wrap items-center justify-between gap-3">
                  <div>
                    <div className="flex items-center gap-2">
                      {selectedRun.status === "completed" ? (
                        <CheckCircle2 className="h-4 w-4 text-emerald-700" />
                      ) : selectedRun.status === "failed" ? (
                        <XCircle className="h-4 w-4 text-[#E0301E]" />
                      ) : (
                        <Loader2 className="h-4 w-4 animate-spin text-[#D04A02]" />
                      )}
                      <h3 className="text-sm font-semibold text-[#1A1A1A]">
                        {selectedRun.pipeline_name}
                      </h3>
                    </div>
                    <p className="mt-0.5 font-mono text-[11px] text-[#666666]">
                      Run: {selectedRun.id} • Env: {selectedRun.environment.toUpperCase()}
                    </p>
                  </div>
                  <div className="text-right">
                    <span className="text-xl font-bold font-mono tabular-nums text-[#1A1A1A]">
                      {selectedRun.progress_pct.toFixed(1)}%
                    </span>
                  </div>
                </div>

                <div className="mt-3 h-2 w-full overflow-hidden rounded-full bg-[#ECECEC]">
                  <div
                    className={`h-full transition-all duration-300 ${
                      selectedRun.status === "failed"
                        ? "bg-[#E0301E]"
                        : selectedRun.status === "completed"
                        ? "bg-emerald-600"
                        : "bg-[#D04A02]"
                    }`}
                    style={{ width: `${Math.min(100, Math.max(2, selectedRun.progress_pct))}%` }}
                  />
                </div>

                {selectedRun.error_message && (
                  <div className="mt-3 rounded border border-[#F3B8B2] bg-[#FEF2F1] px-3 py-1.5 text-xs text-[#9E1C10]">
                    {selectedRun.error_message}
                  </div>
                )}
              </div>

              {/* Compact KPI Strip */}
              <div className="grid grid-cols-2 gap-3 sm:grid-cols-4">
                <div className="rounded-md border border-[#E0E0E0] bg-white p-3">
                  <div className="flex items-center gap-1 text-[11px] text-[#666666]">
                    <Layers className="h-3 w-3" /> Read / Kept
                  </div>
                  <div className="mt-0.5 font-mono text-sm font-bold tabular-nums text-[#1A1A1A]">
                    {selectedRun.rows_read.toLocaleString()}{" "}
                    <span className="text-[11px] font-normal text-[#888888]">
                      / {selectedRun.rows_filtered_in.toLocaleString()}
                    </span>
                  </div>
                </div>

                <div className="rounded-md border border-[#E0E0E0] bg-white p-3">
                  <div className="flex items-center gap-1 text-[11px] text-[#666666]">
                    <CheckCircle2 className="h-3 w-3" /> Written
                  </div>
                  <div className="mt-0.5 font-mono text-sm font-bold tabular-nums text-emerald-700">
                    {selectedRun.rows_written.toLocaleString()}
                  </div>
                </div>

                <div className="rounded-md border border-[#E0E0E0] bg-white p-3">
                  <div className="flex items-center gap-1 text-[11px] text-[#666666]">
                    <Gauge className="h-3 w-3" /> Throughput
                  </div>
                  <div className="mt-0.5 font-mono text-sm font-bold tabular-nums text-[#D04A02]">
                    {selectedRun.throughput_rows_per_sec.toFixed(1)}{" "}
                    <span className="text-[11px] font-normal text-[#888888]">r/s</span>
                  </div>
                </div>

                <div className="rounded-md border border-[#E0E0E0] bg-white p-3">
                  <div className="flex items-center gap-1 text-[11px] text-[#666666]">
                    <Clock className="h-3 w-3" /> Batches / Time
                  </div>
                  <div className="mt-0.5 font-mono text-sm font-bold tabular-nums text-[#1A1A1A]">
                    {selectedRun.batches_processed}{" "}
                    <span className="text-[11px] font-normal text-[#888888]">
                      ({selectedRun.duration_seconds.toFixed(2)}s)
                    </span>
                  </div>
                </div>
              </div>

              {selectedRun.last_watermark && (
                <div className="rounded-md border border-[#F0B999] bg-[#FDF3EE] px-3 py-1.5 text-xs text-[#A83800] font-mono">
                  Watermark Persisted: <strong>{selectedRun.last_watermark}</strong>
                </div>
              )}

              {/* Execution Log Terminal */}
              <div className="rounded-md border border-[#2D2D2D] bg-[#1A1A1A] p-3 text-neutral-200">
                <div className="mb-2 flex items-center gap-1.5 border-b border-[#2D2D2D] pb-1.5 text-[11px] font-semibold text-neutral-400">
                  <Terminal className="h-3.5 w-3.5 text-[#EB8C00]" /> Streaming Data Plane Logs
                </div>
                <div className="max-h-60 overflow-y-auto space-y-0.5 font-mono text-[11px] leading-relaxed">
                  {selectedRun.logs.map((line, i) => (
                    <div
                      key={i}
                      className={
                        line.includes("ERROR")
                          ? "text-[#F9A8A0]"
                          : line.includes("Throttling")
                          ? "text-[#FFB600]"
                          : line.includes("completed")
                          ? "text-emerald-400"
                          : "text-neutral-300"
                      }
                    >
                      {line}
                    </div>
                  ))}
                </div>
              </div>
            </div>
          )}
        </div>
      )}
    </div>
  );
};
