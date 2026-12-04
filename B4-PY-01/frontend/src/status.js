export const STATUS_COLORS = {
  success: "#1a7f37",
  running: "#0969da",
  pending: "#6e7781",
  paused: "#9a6700",
  retrying: "#bc4c00",
  failed: "#cf222e",
  upstream_failed: "#8250df",
};

export function formatDuration(seconds) {
  if (seconds === null || seconds === undefined) return "-";
  if (seconds < 1) return `${Math.round(seconds * 1000)} ms`;
  if (seconds < 60) return `${seconds.toFixed(1)} s`;
  return `${Math.floor(seconds / 60)}m ${Math.round(seconds % 60)}s`;
}

export function formatTime(iso) {
  return iso ? new Date(iso).toLocaleString() : "-";
}
