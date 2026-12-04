import { STATUS_COLORS, formatDuration } from "../status.js";

export default function Gantt({ tasks }) {
  const now = Date.now();
  const entries = Object.entries(tasks);
  const bars = entries
    .filter(([, task]) => task.started_at)
    .map(([id, task]) => ({
      id,
      task,
      start: new Date(task.started_at).getTime(),
      end: task.finished_at ? new Date(task.finished_at).getTime() : now,
    }))
    .sort((a, b) => a.start - b.start);
  const waiting = entries.filter(([, task]) => !task.started_at);

  if (bars.length === 0) {
    return <p className="muted">No task has started yet.</p>;
  }

  const runStart = bars[0].start;
  const runEnd = Math.max(...bars.map((bar) => bar.end));
  const total = Math.max(runEnd - runStart, 1);
  const ticks = [0, 0.5, 1];

  return (
    <div className="gantt">
      {bars.map(({ id, task, start, end }) => {
        const left = ((start - runStart) / total) * 100;
        const width = Math.max(((end - start) / total) * 100, 0.8);
        const seconds = (end - start) / 1000;
        return (
          <div className="gantt-row" key={id}>
            <div className="gantt-label" title={id}>
              {id}
            </div>
            <div className="gantt-track">
              <div
                className="gantt-bar"
                style={{
                  left: `${left}%`,
                  width: `${width}%`,
                  background: STATUS_COLORS[task.state] || "#6e7781",
                }}
                title={`${id}: ${task.state}, ${task.attempts} attempt(s), ${formatDuration(seconds)}`}
              />
            </div>
            <div className="gantt-duration">{formatDuration(seconds)}</div>
          </div>
        );
      })}
      <div className="gantt-row">
        <div />
        <div className="gantt-axis">
          {ticks.map((t) => (
            <span
              key={t}
              style={{
                left: `${t * 100}%`,
                transform: t === 0 ? "none" : t === 1 ? "translateX(-100%)" : "translateX(-50%)",
              }}
            >
              {formatDuration((total / 1000) * t)}
            </span>
          ))}
        </div>
        <div />
      </div>
      {waiting.length > 0 && (
        <p className="muted">
          Not started:{" "}
          {waiting.map(([id, task]) => `${id} (${task.state.replace("_", " ")})`).join(", ")}
        </p>
      )}
    </div>
  );
}
