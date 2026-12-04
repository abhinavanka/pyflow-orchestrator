import { Bar, BarChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { api } from "../api.js";
import { usePolling } from "../hooks.js";
import { formatDuration } from "../status.js";

function Card({ label, value }) {
  return (
    <div className="panel stat">
      <div className="label">{label}</div>
      <div className="stat-value">{value}</div>
    </div>
  );
}

export default function Metrics() {
  const { data, error, loading } = usePolling(api.getMetrics, 5000);

  if (error && !data) return <div className="error">Cannot reach the API: {error}</div>;
  if (loading && !data) return <p className="muted">Loading...</p>;

  const rate = data.success_rate === null ? "-" : `${(data.success_rate * 100).toFixed(1)}%`;
  const chartData = data.dags
    .filter((dag) => dag.avg_duration_seconds !== null)
    .map((dag) => ({ name: dag.dag_id, seconds: dag.avg_duration_seconds }));

  return (
    <>
      <h1>Metrics</h1>
      <div className="stat-grid">
        <Card label="Total runs" value={data.total_runs} />
        <Card label="Active now" value={data.active_runs} />
        <Card label="Success rate" value={rate} />
        <Card label="Failed in last 24h" value={data.failed_last_24h} />
      </div>

      <div className="panel">
        <h2>Average duration per workflow (seconds)</h2>
        {chartData.length === 0 ? (
          <p className="muted">No finished runs yet.</p>
        ) : (
          <div style={{ width: "100%", height: 300 }}>
            <ResponsiveContainer>
              <BarChart data={chartData} margin={{ top: 8, right: 16, bottom: 8, left: 0 }}>
                <CartesianGrid strokeDasharray="3 3" />
                <XAxis dataKey="name" />
                <YAxis />
                <Tooltip formatter={(value) => [`${value} s`, "Average duration"]} />
                <Bar dataKey="seconds" fill="#0969da" />
              </BarChart>
            </ResponsiveContainer>
          </div>
        )}
      </div>

      <div className="panel">
        <h2>Per workflow</h2>
        {data.dags.length === 0 ? (
          <p className="muted">No runs yet.</p>
        ) : (
          <table>
            <thead>
              <tr>
                <th>Workflow</th>
                <th>Runs</th>
                <th>Success</th>
                <th>Failed</th>
                <th>Avg duration</th>
                <th>Max duration</th>
              </tr>
            </thead>
            <tbody>
              {data.dags.map((dag) => (
                <tr key={dag.dag_id}>
                  <td>
                    <strong>{dag.dag_id}</strong>
                  </td>
                  <td>{dag.runs}</td>
                  <td>{dag.success}</td>
                  <td>{dag.failed}</td>
                  <td>{formatDuration(dag.avg_duration_seconds)}</td>
                  <td>{formatDuration(dag.max_duration_seconds)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>
    </>
  );
}
