import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { api, liveSocket, type AlertRule, type LogRow, type Summary, type TimeseriesPoint } from "./api";

const LEVELS = ["INFO", "WARN", "ERROR", "DEBUG"];
const SERVICES = ["api", "worker", "checkout", "auth"];
const MESSAGES = [
  "request completed", "db query slow", "timeout calling upstream",
  "cache miss", "payment processed", "retrying connection", "health check ok",
];

function sampleEvents(n: number) {
  return Array.from({ length: n }, () => ({
    level: LEVELS[Math.floor(Math.random() * LEVELS.length)],
    service: SERVICES[Math.floor(Math.random() * SERVICES.length)],
    message: MESSAGES[Math.floor(Math.random() * MESSAGES.length)],
    fields: { region: "us-east", version: "1.4.2" },
    trace_id: Math.random().toString(16).slice(2, 10),
  }));
}

export default function App() {
  const [apiKey, setApiKey] = useState(() => localStorage.getItem("apiKey") ?? "");
  const [summary, setSummary] = useState<Summary | null>(null);
  const [points, setPoints] = useState<TimeseriesPoint[]>([]);
  const [dsl, setDsl] = useState("level:ERROR");
  const [rows, setRows] = useState<LogRow[]>([]);
  const [live, setLive] = useState(false);
  const [liveRows, setLiveRows] = useState<LogRow[]>([]);
  const [rules, setRules] = useState<AlertRule[]>([]);
  const [ruleName, setRuleName] = useState("Error spike");
  const [ruleType, setRuleType] = useState("threshold");
  const [threshold, setThreshold] = useState(50);
  const [error, setError] = useState("");
  const socketRef = useRef<WebSocket | null>(null);

  const refresh = useCallback(async () => {
    if (!apiKey) return;
    try {
      const [s, t, r] = await Promise.all([
        api.summary(apiKey), api.timeseries(apiKey), api.listRules(apiKey),
      ]);
      setSummary(s); setPoints(t.points); setRules(r.rules); setError("");
    } catch (e) {
      setError(e instanceof Error ? e.message : "Failed to load");
    }
  }, [apiKey]);

  useEffect(() => { void refresh(); }, [refresh]);

  const chart = useMemo(() => {
    const byMinute = new Map<string, { total: number; errors: number }>();
    for (const p of points) {
      const entry = byMinute.get(p.minute) ?? { total: 0, errors: 0 };
      entry.total += p.count;
      if (p.level === "ERROR" || p.level === "FATAL") entry.errors += p.count;
      byMinute.set(p.minute, entry);
    }
    return [...byMinute.entries()].sort(([a], [b]) => a.localeCompare(b));
  }, [points]);
  const maxCount = Math.max(1, ...chart.map(([, v]) => v.total));

  async function runQuery() {
    try {
      const result = await api.query(apiKey, dsl);
      setRows(result.rows); setError("");
    } catch (e) {
      setError(e instanceof Error ? e.message : "Query failed");
    }
  }

  async function sendSamples() {
    try {
      await api.ingest(apiKey, sampleEvents(200));
      setTimeout(() => void refresh(), 1500);
    } catch (e) {
      setError(e instanceof Error ? e.message : "Ingest failed");
    }
  }

  function toggleLive() {
    if (live) {
      socketRef.current?.close();
      socketRef.current = null;
      setLive(false);
      return;
    }
    const ws = liveSocket(apiKey, dsl);
    ws.onmessage = (msg) => {
      const data = JSON.parse(msg.data);
      if (data.type === "log") {
        setLiveRows((prev) => [data.event as LogRow, ...prev].slice(0, 200));
      }
    };
    ws.onclose = () => setLive(false);
    socketRef.current = ws;
    setLive(true);
  }

  async function addRule() {
    try {
      await api.createRule(apiKey, {
        name: ruleName, dsl, rule_type: ruleType,
        threshold_value: threshold, window_minutes: 5, min_count: 10,
      });
      await refresh();
    } catch (e) {
      setError(e instanceof Error ? e.message : "Could not create rule");
    }
  }

  return (
    <main className="page">
      <header>
        <h1>Log Analytics</h1>
        <p>Multi-tenant ingestion, search, live tail, and alerting.</p>
      </header>

      <section className="card">
        <label>
          API key
          <input
            value={apiKey}
            placeholder="log_… (create one with scripts/seed_demo.py)"
            onChange={(e) => { setApiKey(e.target.value); localStorage.setItem("apiKey", e.target.value); }}
          />
        </label>
        <div className="row">
          <button onClick={() => void refresh()}>Refresh</button>
          <button onClick={() => void sendSamples()}>Send 200 sample logs</button>
        </div>
        {error && <p className="error">{error}</p>}
      </section>

      <section className="grid">
        <div className="card stat"><span>Total (1h)</span><strong>{summary?.total ?? "–"}</strong></div>
        <div className="card stat"><span>Errors (1h)</span><strong>{summary?.errors ?? "–"}</strong></div>
        <div className="card stat"><span>Error rate</span><strong>{summary ? `${(summary.error_rate * 100).toFixed(1)}%` : "–"}</strong></div>
        <div className="card stat"><span>Top service</span><strong>{summary?.top_services[0]?.service ?? "–"}</strong></div>
      </section>

      <section className="card">
        <h2>Volume per minute</h2>
        <div className="chart">
          {chart.map(([minute, v]) => (
            <div key={minute} className="bar-wrap" title={`${minute}: ${v.total} logs, ${v.errors} errors`}>
              <div className="bar" style={{ height: `${(v.total / maxCount) * 100}%` }} />
              <div className="bar errors" style={{ height: `${(v.errors / maxCount) * 100}%` }} />
            </div>
          ))}
          {chart.length === 0 && <p className="muted">No data yet. Send sample logs to see volume.</p>}
        </div>
      </section>

      <section className="card">
        <h2>Search</h2>
        <div className="row">
          <input className="grow" value={dsl} onChange={(e) => setDsl(e.target.value)}
            placeholder='level:ERROR AND service:api AND message~"timeout"' />
          <button onClick={() => void runQuery()}>Run query</button>
          <button onClick={toggleLive}>{live ? "Stop live tail" : "Live tail"}</button>
        </div>
        <LogTable rows={live ? liveRows : rows} />
      </section>

      <section className="card">
        <h2>Alert rules</h2>
        <div className="row">
          <input value={ruleName} onChange={(e) => setRuleName(e.target.value)} placeholder="Rule name" />
          <select value={ruleType} onChange={(e) => setRuleType(e.target.value)}>
            <option value="threshold">Threshold</option>
            <option value="anomaly">Anomaly (z-score)</option>
          </select>
          <input type="number" value={threshold} onChange={(e) => setThreshold(Number(e.target.value))} />
          <button onClick={() => void addRule()}>Add rule (uses search DSL)</button>
        </div>
        <ul className="rules">
          {rules.map((r) => (
            <li key={r.id}>
              <span>{r.name} — {r.rule_type} &gt; {r.threshold_value} / {r.window_minutes}m · <code>{r.dsl || "(all)"}</code></span>
              <button onClick={() => void api.deleteRule(apiKey, r.id).then(refresh)}>Delete</button>
            </li>
          ))}
        </ul>
      </section>
    </main>
  );
}

function LogTable({ rows }: { rows: LogRow[] }) {
  if (rows.length === 0) return <p className="muted">No logs to show.</p>;
  return (
    <table>
      <thead><tr><th>Time</th><th>Level</th><th>Service</th><th>Message</th></tr></thead>
      <tbody>
        {rows.map((r) => (
          <tr key={r.event_id}>
            <td>{new Date(r.ts).toLocaleTimeString()}</td>
            <td><span className={`badge ${r.level.toLowerCase()}`}>{r.level}</span></td>
            <td>{r.service}</td>
            <td>{r.message}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}
