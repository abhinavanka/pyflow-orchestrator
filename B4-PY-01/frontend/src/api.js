// Empty VITE_API_URL means "same address as this page" (the hosted build).
const BASE = import.meta.env.VITE_API_URL ?? (import.meta.env.PROD ? "" : "http://localhost:8000");

async function request(method, path) {
  const response = await fetch(BASE + path, { method });
  if (!response.ok) {
    let detail = response.statusText;
    try {
      const data = await response.json();
      detail = typeof data.detail === "string" ? data.detail : JSON.stringify(data.detail);
    } catch {
      // keep the status text
    }
    throw new Error(`${response.status}: ${detail}`);
  }
  return response.status === 204 ? null : response.json();
}

export const api = {
  listDags: () => request("GET", "/dags"),
  getDag: (id) => request("GET", `/dags/${id}`),
  triggerDag: (id) => request("POST", `/dags/${id}/runs`),
  pauseDag: (id) => request("POST", `/dags/${id}/pause`),
  resumeDag: (id) => request("POST", `/dags/${id}/resume`),
  listRuns: (params = {}) => {
    const query = new URLSearchParams(
      Object.entries(params).filter(([, value]) => value),
    ).toString();
    return request("GET", `/runs${query ? `?${query}` : ""}`);
  },
  getRun: (id) => request("GET", `/runs/${id}`),
  getLogs: (id, afterId = 0) => request("GET", `/runs/${id}/logs?after_id=${afterId}&limit=2000`),
  pauseRun: (id) => request("POST", `/runs/${id}/pause`),
  resumeRun: (id) => request("POST", `/runs/${id}/resume`),
  getMetrics: () => request("GET", "/metrics"),
};

