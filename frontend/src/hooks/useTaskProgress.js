import { useState, useEffect, useRef } from "react";
import { WS_BASE } from "../config";

/**
 * useTaskProgress — opens a WebSocket to /ws/{taskId} and streams
 * { percent, stage, status } progress events from the Celery worker.
 *
 * Returns:
 *   progress  — { percent: number, stage: string, status: string }
 *   result    — { downloadUrl: string, report: object } | null  (set on completion)
 *   error     — string | null
 */
export function useTaskProgress(taskId) {
  const [progress, setProgress] = useState({
    percent: 0,
    stage: "Idle",
    status: "idle",
  });
  const [result, setResult] = useState(null);
  const [wsError, setWsError] = useState(null);
  const wsRef = useRef(null);

  useEffect(() => {
    if (!taskId) return;

    // Reset state for a new task
    setProgress({ percent: 0, stage: "Queued", status: "pending" });
    setResult(null);
    setWsError(null);

    const ws = new WebSocket(`${WS_BASE}/ws/${taskId}`);
    wsRef.current = ws;
    let pollTimer;
    let reconnectTimer;
    let stopped = false;

    const applyStatus = (data) => {
      setProgress({
        percent: data.percent ?? 0,
        stage: data.stage ?? "Processing",
        status: data.status ?? "processing",
      });
      if (data.status === "done") {
        setResult({
          download_url: data.download_url,
          download_url_parquet: data.download_url_parquet,
          download_url_excel: data.download_url_excel,
          lineage_url: data.lineage_url,
          report: data.report ?? {},
        });
        stopped = true;
      } else if (data.status === "error") {
        setWsError(data.error ?? "Processing failed");
        stopped = true;
      }
    };

    const pollStatus = async () => {
      if (stopped) return;
      try {
        const response = await fetch(`${WS_BASE.replace(/^ws/, "http")}/status/${taskId}`);
        if (response.ok) {
          applyStatus(await response.json());
        }
      } catch (err) {
        console.error("[Status] Poll failed:", err);
      }
      if (!stopped) pollTimer = window.setTimeout(pollStatus, 1000);
    };

    const reconnect = () => {
      if (!stopped) {
        pollStatus();
      }
    };

    ws.onopen = () => {
      console.log(`[WS] Connected for task ${taskId}`);
    };

    ws.onmessage = (event) => {
      try {
        const data = JSON.parse(event.data);

        applyStatus(data);
        if (data.status === "done" || data.status === "error") {
          ws.close();
        }
      } catch (err) {
        console.error("[WS] Failed to parse message:", err);
      }
    };

    ws.onerror = (e) => {
      console.error("[WS] Connection error:", e);
      reconnectTimer = window.setTimeout(reconnect, 250);
    };

    ws.onclose = (e) => {
      if (!stopped && e.code !== 1000) reconnect();
    };

    // Cleanup: close socket when taskId changes or component unmounts
    return () => {
      if (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING) {
        ws.close();
      }
      stopped = true;
      window.clearTimeout(pollTimer);
      window.clearTimeout(reconnectTimer);
    };
  }, [taskId]);

  return { progress, result, wsError };
}
