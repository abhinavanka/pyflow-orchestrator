import { STATUS_COLORS } from "../status.js";

export default function StatusBadge({ status }) {
  const color = STATUS_COLORS[status] || "#6e7781";
  return (
    <span className="badge" style={{ background: color }}>
      {status ? status.replace("_", " ") : "never run"}
    </span>
  );
}
