import { useState } from "react";
import { Link } from "react-router-dom";
import { api } from "../api.js";
import { usePolling } from "../hooks.js";
import StatusBadge from "../components/StatusBadge.jsx";
import { formatDuration, formatTime } from "../status.js";

const STATUSES = ["", "running", "paused", "success", "failed"];

function runSeconds(run) {
  if (!run.started_at) return null;
  const end = run.finished_at ? new Date(run.finished_at).getTime() : Date.now();
  return (end - new Date(run.started_at).getTime()) / 1000;
}

export default function Runs() {
  const [status, setStatus] = useState("");
  const { data, error, loading } = usePolling(() => api.listRuns({ status }), 3000, [status]);
  const runs = data ? [...data].reverse() : [];

  return (
    <>
      <h1>Run history</h1>
      {error && <div className="error">Cannot reach the API: {error}</div>}

      <div className="toolbar">
        <label>
          Status{" "}
          <select value={status} onChange={(event) => setStatus(event.target.value)}>
            {STATUSES.map((value) => (
              <option key={value} value={value}>
                {value || "all"}
              </option>
            ))}
          </select>
        </label>
        {data && (
          <span className="muted">
            {data.length} run(s){runs.length > 200 ? ", showing the latest 200" : ""}
          </span>
        )}
      </div>

      <div className="panel">
        {loading && !data ? (
          <p className="muted">Loading...</p>
        ) : runs.length === 0 ? (
          <p className="muted">No runs yet. Trigger a workflow from the Workflows page.</p>
        ) : (
          <table>
            <thead>
              <tr>
                <th>Run</th>
                <th>Workflow</th>
                <th>Status</th>
                <th>Started</th>
                <th>Duration</th>
                <th>Scheduled for</th>
              </tr>
            </thead>
            <tbody>
              {runs.slice(0, 200).map((run) => (
                <tr key={run.run_id}>
                  <td>
                    <Link to={`/runs/${run.run_id}`}>
                      <code>{run.run_id.slice(0, 8)}</code>
                    </Link>
                  </td>
                  <td>{run.dag_id}</td>
                  <td>
                    <StatusBadge status={run.status} />
                  </td>
                  <td>{formatTime(run.started_at)}</td>
                  <td>{formatDuration(runSeconds(run))}</td>
                  <td>{run.scheduled_for ? formatTime(run.scheduled_for) : "-"}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>
    </>
  );
}
