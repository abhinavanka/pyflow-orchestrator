import { useEffect, useRef } from "react";

const LEVEL_COLORS = { ERROR: "#ff7b72", WARNING: "#e3b341", INFO: "#c9d1d9" };

export default function LogPanel({ logs, taskIds, taskFilter, onFilterChange }) {
  const box = useRef(null);
  const visible = taskFilter ? logs.filter((line) => line.task_id === taskFilter) : logs;

  useEffect(() => {
    if (box.current) box.current.scrollTop = box.current.scrollHeight;
  }, [visible.length]);

  return (
    <>
      <div className="log-toolbar">
        <select value={taskFilter} onChange={(event) => onFilterChange(event.target.value)}>
          <option value="">All tasks</option>
          {taskIds.map((id) => (
            <option key={id} value={id}>
              {id}
            </option>
          ))}
        </select>
        <span className="muted">{visible.length} lines, updating live</span>
      </div>
      <div className="logs" ref={box}>
        {visible.length === 0 ? (
          <span className="muted">No log lines yet.</span>
        ) : (
          visible.map((line) => (
            <div key={line.id}>
              <span className="log-time">{new Date(line.ts).toLocaleTimeString()}</span>{" "}
              <span className="log-task">[{line.task_id}]</span>{" "}
              <span style={{ color: LEVEL_COLORS[line.level] || "#c9d1d9" }}>{line.level}</span>{" "}
              {line.message}
            </div>
          ))
        )}
      </div>
    </>
  );
}
