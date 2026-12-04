import StatusBadge from "./StatusBadge.jsx";
import { formatDuration } from "../status.js";

export default function TaskGraph({ levels, tasks }) {
  const columns =
    Array.isArray(levels) && levels.length
      ? levels.map((level) => (Array.isArray(level) ? level : [level]))
      : [Object.keys(tasks)];

  return (
    <div className="graph">
      {columns.map((ids, index) => (
        <div className="graph-col" key={index}>
          <div className="graph-title muted">Step {index + 1}</div>
          {ids.map((id) => {
            const task = tasks[id];
            return (
              <div className="task-card" key={id}>
                <strong>{id}</strong>
                {task ? (
                  <>
                    <div>
                      <StatusBadge status={task.state} />
                    </div>
                    <div className="muted">
                      attempts {task.attempts} | {formatDuration(task.duration_seconds)}
                    </div>
                  </>
                ) : (
                  <div className="muted">-</div>
                )}
              </div>
            );
          })}
        </div>
      ))}
    </div>
  );
}
