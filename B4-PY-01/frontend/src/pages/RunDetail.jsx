import { useEffect, useRef, useState } from "react";
import { Link, useParams } from "react-router-dom";
import { api } from "../api.js";
import { usePolling } from "../hooks.js";
import StatusBadge from "../components/StatusBadge.jsx";
import TaskGraph from "../components/TaskGraph.jsx";
import Gantt from "../components/Gantt.jsx";
import LogPanel from "../components/LogPanel.jsx";
import { formatDuration, formatTime } from "../status.js";

export default function RunDetail() {
  const { runId } = useParams();
  const { data: run, error, refresh } = usePolling(() => api.getRun(runId), 1500, [runId]);
  const [levels, setLevels] = useState(null);
  const [logs, setLogs] = useState([]);
  const [taskFilter, setTaskFilter] = useState("");
  const [actionError, setActionError] = useState(null);
  const lastId = useRef(0);
  const dagId = run ? run.dag_id : null;

  useEffect(() => {
    if (!dagId) return;
    api
      .getDag(dagId)
      .then((dag) => setLevels(dag.execution_levels))
      .catch(() => setLevels(null));
  }, [dagId]);

  useEffect(() => {
    setLogs([]);
    lastId.current = 0;
    let cancelled = false;

    async function load() {
      try {
        const lines = await api.getLogs(runId, lastId.current);
        if (!cancelled && lines.length) {
          lastId.current = lines[lines.length - 1].id;
          setLogs((previous) => [...previous, ...lines]);
        }
      } catch {
        // the next poll retries
      }
    }

    load();
    const timer = setInterval(load, 1500);
    return () => {
      cancelled = true;
      clearInterval(timer);
    };
  }, [runId]);

  async function control(action) {
    setActionError(null);
    try {
      await action();
      refresh();
    } catch (err) {
      setActionError(err.message);
    }
  }

  if (error && !run) return <div className="error">Cannot load run: {error}</div>;
  if (!run) return <p className="muted">Loading...</p>;

  const end = run.finished_at ? new Date(run.finished_at).getTime() : Date.now();
  const seconds = (end - new Date(run.started_at).getTime()) / 1000;
  const active = run.status === "running" || run.status === "paused";

  return (
    <>
      <p>
        <Link to="/runs">&larr; All runs</Link>
      </p>
      <div className="page-head">
        <h1>
          {run.dag_id} <StatusBadge status={run.status} />
        </h1>
        {active && (
          <div>
            {run.status === "paused" ? (
              <button className="primary" onClick={() => control(() => api.resumeRun(runId))}>
                Resume run
              </button>
            ) : (
              <button onClick={() => control(() => api.pauseRun(runId))}>Pause run</button>
            )}
          </div>
        )}
      </div>
      {actionError && <div className="error">{actionError}</div>}

      <div className="panel info-grid">
        <div>
          <div className="label">Run ID</div>
          <code>{run.run_id}</code>
        </div>
        <div>
          <div className="label">Started</div>
          {formatTime(run.started_at)}
        </div>
        <div>
          <div className="label">Duration</div>
          {formatDuration(seconds)}
          {active ? " (running)" : ""}
        </div>
        {run.scheduled_for && (
          <div>
            <div className="label">Scheduled for</div>
            {formatTime(run.scheduled_for)}
          </div>
        )}
      </div>

      <div className="panel">
        <h2>Task states</h2>
        <TaskGraph levels={levels} tasks={run.tasks} />
      </div>

      <div className="panel">
        <h2>Timeline</h2>
        <Gantt tasks={run.tasks} />
      </div>

      <div className="panel">
        <h2>Logs</h2>
        <LogPanel
          logs={logs}
          taskIds={Object.keys(run.tasks)}
          taskFilter={taskFilter}
          onFilterChange={setTaskFilter}
        />
      </div>
    </>
  );
}
