import { useState } from "react";
import { api } from "../api.js";
import { usePolling } from "../hooks.js";
import StatusBadge from "../components/StatusBadge.jsx";
import { formatTime } from "../status.js";

export default function Dags() {
  const { data: dags, error, loading, refresh } = usePolling(api.listDags, 3000);
  const [actionError, setActionError] = useState(null);

  async function act(action) {
    setActionError(null);
    try {
      await action();
      refresh();
    } catch (err) {
      setActionError(err.message);
    }
  }

  return (
    <>
      <h1>Workflows</h1>
      {error && <div className="error">Cannot reach the API: {error}</div>}
      {actionError && <div className="error">{actionError}</div>}

      <div className="panel">
        {loading && !dags ? (
          <p className="muted">Loading...</p>
        ) : dags && dags.length === 0 ? (
          <p className="muted">
            No workflows yet. Submit one with <code>python -m pyflow.cli submit file.json</code>.
          </p>
        ) : (
          <table>
            <thead>
              <tr>
                <th>Workflow</th>
                <th>Schedule</th>
                <th>Tasks</th>
                <th>Last run</th>
                <th>Actions</th>
              </tr>
            </thead>
            <tbody>
              {(dags || []).map((dag) => (
                <tr key={dag.dag_id}>
                  <td>
                    <strong>{dag.dag_id}</strong> {dag.is_paused && <StatusBadge status="paused" />}
                    <div className="muted">{dag.description}</div>
                  </td>
                  <td>
                    {dag.schedule ? <code>{dag.schedule}</code> : <span className="muted">manual</span>}
                  </td>
                  <td>{dag.task_count}</td>
                  <td>
                    {dag.last_run ? (
                      <>
                        <StatusBadge status={dag.last_run.status} />{" "}
                        <span className="muted">{formatTime(dag.last_run.started_at)}</span>
                      </>
                    ) : (
                      <span className="muted">never run</span>
                    )}
                  </td>
                  <td>
                    <button
                      className="primary"
                      disabled={dag.is_paused}
                      onClick={() => act(() => api.triggerDag(dag.dag_id))}
                    >
                      Trigger
                    </button>
                    {dag.is_paused ? (
                      <button onClick={() => act(() => api.resumeDag(dag.dag_id))}>Resume</button>
                    ) : (
                      <button onClick={() => act(() => api.pauseDag(dag.dag_id))}>Pause</button>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>
    </>
  );
}
