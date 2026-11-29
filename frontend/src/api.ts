export interface LogRow {
  ts: string;
  level: string;
  service: string;
  message: string;
  fields: Record<string, string>;
  trace_id: string;
  event_id: string;
}

export interface Summary {
  total: number;
  errors: number;
  error_rate: number;
  top_services: { service: string; count: number }[];
}

export interface TimeseriesPoint {
  minute: string;
  level: string;
  count: number;
}

export interface AlertRule {
  id: string;
  name: string;
  dsl: string;
  rule_type: string;
  threshold_value: number;
  window_minutes: number;
  min_count: number;
  enabled: boolean;
}

async function request<T>(apiKey: string, path: string, init?: RequestInit): Promise<T> {
  const resp = await fetch(`/api${path}`, {
    ...init,
    headers: {
      "Content-Type": "application/json",
      "X-API-Key": apiKey,
      ...(init?.headers ?? {}),
    },
  });
  if (!resp.ok) {
    const body = await resp.json().catch(() => ({}));
    throw new Error(body.detail ?? `Request failed (${resp.status})`);
  }
  if (resp.status === 204) return undefined as T;
  return (await resp.json()) as T;
}

export const api = {
  summary: (key: string, minutes = 60) =>
    request<Summary>(key, `/v1/stats/summary?minutes=${minutes}`),
  timeseries: (key: string, minutes = 60) =>
    request<{ points: TimeseriesPoint[] }>(key, `/v1/stats/timeseries?minutes=${minutes}`),
  query: (key: string, dsl: string, limit = 100) =>
    request<{ count: number; rows: LogRow[] }>(key, "/v1/query", {
      method: "POST",
      body: JSON.stringify({ dsl, limit }),
    }),
  ingest: (key: string, events: unknown[]) =>
    request<{ accepted: number }>(key, "/v1/ingest", {
      method: "POST",
      body: JSON.stringify({ events }),
    }),
  listRules: (key: string) => request<{ rules: AlertRule[] }>(key, "/v1/alert-rules"),
  createRule: (key: string, rule: Partial<AlertRule> & { channels?: object }) =>
    request<AlertRule>(key, "/v1/alert-rules", {
      method: "POST",
      body: JSON.stringify(rule),
    }),
  deleteRule: (key: string, id: string) =>
    request<void>(key, `/v1/alert-rules/${id}`, { method: "DELETE" }),
};

export function liveSocket(apiKey: string, dsl: string): WebSocket {
  const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
  const params = new URLSearchParams({ api_key: apiKey, dsl });
  return new WebSocket(`${proto}//${window.location.host}/ws/live?${params}`);
}
