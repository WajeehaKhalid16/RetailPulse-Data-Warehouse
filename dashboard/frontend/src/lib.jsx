import { useCallback, useEffect, useRef, useState } from "react";

// ---------------------------------------------------------------- data access (read-only GET requests)
export function useApi(path, intervalMs, refreshKey = 0) {
  const [state, setState] = useState({ data: null, error: null, loading: true, fetchedAt: null });
  const timer = useRef(null);
  const load = useCallback(async (url) => {
    try {
      const res = await fetch(url || path, { headers: { Accept: "application/json" } });
      const body = await res.json().catch(() => null);
      if (!res.ok) {
        const msg = body?.error ? `${body.error}${body.detail ? `: ${body.detail}` : ""}`
          : "The dashboard API is not reachable. Start the backend: py dashboard/backend/run_api.py";
        setState((s) => ({ ...s, error: msg, loading: false, fetchedAt: new Date() }));
        return;
      }
      setState({ data: body, error: null, loading: false, fetchedAt: new Date() });
    } catch (e) {
      setState((s) => ({ ...s, error: "The dashboard API is not reachable. Start the backend (run_api.py).", loading: false, fetchedAt: new Date() }));
    }
  }, [path]);
  useEffect(() => {
    load();
    if (intervalMs) timer.current = setInterval(() => { if (!document.hidden) load(); }, intervalMs);
    return () => clearInterval(timer.current);
  }, [load, intervalMs, refreshKey]);
  return { ...state, reload: load };
}

// ---------------------------------------------------------------- formatting
const isNum = (v) => typeof v === "number" && Number.isFinite(v);
export const NA = <span className="na">Not available</span>;
export const fmtInt = (v) => (isNum(v) ? Math.round(v).toLocaleString("en-US") : null);
export const fmtMoney = (v, digits = 2) => (isNum(v) ? v.toLocaleString("en-US", { minimumFractionDigits: digits, maximumFractionDigits: digits }) : null);
export const fmtCompact = (v) => {
  if (!isNum(v)) return "";
  const a = Math.abs(v);
  if (a >= 1e6) return `${(v / 1e6).toFixed(a >= 1e7 ? 0 : 1)}M`;
  if (a >= 1e3) return `${(v / 1e3).toFixed(a >= 1e4 ? 0 : 1)}k`;
  return `${Math.round(v * 100) / 100}`;
};
export const fmtPct = (v, digits = 1) => (isNum(v) ? `${v.toFixed(digits)}%` : null);
export const show = (v) => (v === null || v === undefined || v === "" ? NA : v);
export const fmtTime = (iso) => {
  if (!iso) return null;
  const d = new Date(iso);
  return Number.isNaN(d.getTime()) ? String(iso) : d.toLocaleString("en-GB", { day: "2-digit", month: "short", year: "numeric", hour: "2-digit", minute: "2-digit", second: "2-digit" });
};
export const fmtClock = (d) => (d ? d.toLocaleTimeString("en-GB") : "");
export const fmtBytes = (b) => (isNum(b) ? (b >= 1048576 ? `${(b / 1048576).toFixed(1)} MB` : `${Math.max(1, Math.round(b / 1024))} KB`) : null);
export const rowsToObjects = (entry) => (entry?.rows || []).map((r) => Object.fromEntries(entry.columns.map((c, i) => [c, r[i]])));
export const shortMonth = (r) => `${String(r.month_name || "").slice(0, 3)} ${String(r.year).slice(2)}`;

// ---------------------------------------------------------------- chart theme
export const C = { pink: "#EC4899", purple: "#8B5CF6", orchid: "#C084FC", green: "#2FA37A", red: "#E5484D", lilac: "#A78BFA", mauve: "#B79BC4", rose: "#F9A8D4", grid: "#F6D5E5", axis: "#8E6F9C" };
export const SERIES = [C.pink, C.purple, C.rose, C.lilac, C.orchid, C.mauve];
export const axisProps = { stroke: C.grid, tick: { fill: C.axis, fontSize: 12 }, tickLine: false };
export const tooltipProps = {
  contentStyle: { background: "#FFFFFF", border: "1px solid #F3C4DC", borderRadius: 8, color: "#45304F", fontSize: 12.5, boxShadow: "0 4px 14px rgba(190,80,140,0.12)" },
  itemStyle: { color: "#45304F" }, labelStyle: { color: "#2E1A3B", fontWeight: 600 }, cursor: { fill: "rgba(219,39,119,0.06)" },
};

// ---------------------------------------------------------------- building blocks
export function Panel({ title, sub, right, children, style }) {
  return (
    <section className="panel" style={style}>
      <div className="panel-head">
        <div>
          <h2 className="panel-title">{title}</h2>
          {sub ? <div className="panel-sub">{sub}</div> : null}
        </div>
        {right}
      </div>
      {children}
    </section>
  );
}

export function Kpi({ label, value, note, accent }) {
  return (
    <div className={`kpi${accent ? " accent" : ""}`}>
      <div className="kpi-label">{label}</div>
      <div className="kpi-value">{show(value)}</div>
      {note ? <div className="kpi-note">{note}</div> : null}
    </div>
  );
}

export function Pill({ kind = "", children }) {
  return <span className={`pill ${kind}`}><span className="dot" />{children}</span>;
}

export function Tag({ kind = "", children }) {
  return <span className={`tag ${kind}`}>{children}</span>;
}

export function Item({ label, children }) {
  return <div className="item"><span className="label">{label}</span><span className="value">{children}</span></div>;
}

export function Meter({ label, value, max, right, blue }) {
  const pct = isNum(value) && isNum(max) && max > 0 ? Math.min(100, (value / max) * 100) : 0;
  return (
    <div className="meter">
      <div className="meter-head"><span>{label}</span><b>{right}</b></div>
      <div className="bar-track"><div className={`bar-fill${blue ? " blue" : ""}`} style={{ width: `${pct}%` }} /></div>
    </div>
  );
}

export function Loading({ what = "data" }) {
  return <div className="loading"><span className="spinner" />Loading {what} from MySQL…</div>;
}

export function ErrorBanner({ message }) {
  return <div className="banner error"><strong>Connection problem.</strong><span>{message}</span><span className="panel-sub">No values are shown until real data is available.</span></div>;
}

export function PageState({ api, children }) {
  if (api.loading && !api.data) return <Loading />;
  if (api.error && !api.data) return <ErrorBanner message={api.error} />;
  return (
    <>
      {api.error ? <ErrorBanner message={`${api.error} Showing the last values received at ${fmtClock(api.fetchedAt)}.`} /> : null}
      {children(api.data)}
    </>
  );
}

export const PIPE = {
  running: { kind: "ok", text: "Running" },
  completed: { kind: "ok", text: "Stopped · last run completed" },
  stopped: { kind: "warn", text: "Stopped" },
  error: { kind: "bad", text: "Stopped · last run had an error" },
  not_available: { kind: "", text: "Stopped · no status file" },
};

export function PipelinePill({ pipeline }) {
  const p = PIPE[pipeline?.state] || PIPE.not_available;
  return <Pill kind={p.kind}>{p.text}</Pill>;
}

export function DataTable({ columns, rows, empty = "No rows." }) {
  if (!rows || rows.length === 0) return <div className="empty">{empty}</div>;
  return (
    <div className="table-wrap">
      <table>
        <thead><tr>{columns.map((c) => <th key={c.key} className={c.num ? "num" : ""}>{c.label}</th>)}</tr></thead>
        <tbody>
          {rows.map((r, i) => (
            <tr key={i}>{columns.map((c) => <td key={c.key} className={c.num ? "num" : ""}>{c.render ? c.render(r[c.key], r) : show(r[c.key])}</td>)}</tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
