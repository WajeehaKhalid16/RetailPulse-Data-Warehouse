import { useState } from "react";
import { Pill, PIPE, fmtClock, useApi } from "./lib.jsx";
import Overview from "./pages/Overview.jsx";
import Pipeline from "./pages/Pipeline.jsx";
import Shedding from "./pages/Shedding.jsx";
import Warehouse from "./pages/Warehouse.jsx";
import Analytics from "./pages/Analytics.jsx";

const PAGES = [
  { id: "overview", label: "Overview", title: "Overview", crumb: "Warehouse totals and pipeline health", Page: Overview },
  { id: "pipeline", label: "Live Pipeline", title: "Live Pipeline Monitoring", crumb: "MESHJOIN, online stream and periodic groups", Page: Pipeline },
  { id: "shedding", label: "Load Shedding", title: "Load Shedding", crumb: "Peak shedding and non-peak recovery", Page: Shedding },
  { id: "warehouse", label: "Data Warehouse", title: "Data Warehouse", crumb: "Star schema, tables and relationships", Page: Warehouse },
  { id: "analytics", label: "Business Analytics", title: "Business Analytics", crumb: "Results of the project's OLAP queries", Page: Analytics },
];

export default function App() {
  const [page, setPage] = useState(() => (PAGES.some((p) => p.id === window.location.hash.slice(1)) ? window.location.hash.slice(1) : "overview"));
  const [refreshKey, setRefreshKey] = useState(0);
  const [stamp, setStamp] = useState(null);
  const health = useApi("/api/health", 5000, refreshKey);
  const current = PAGES.find((p) => p.id === page);
  const h = health.data?.data;
  const connected = !health.error && h?.database_connected;
  const pipe = PIPE[h?.pipeline_state] || PIPE.not_available;
  const go = (id) => { setPage(id); window.location.hash = id; setStamp(null); };

  return (
    <div className="shell">
      <aside className="sidebar">
        <div className="brand">
          <div className="brand-name">Retail<span>Pulse</span></div>
          <div className="brand-sub">Data Warehouse Monitoring</div>
        </div>
        <nav className="nav">
          {PAGES.map((p) => (
            <button key={p.id} className={p.id === page ? "active" : ""} onClick={() => go(p.id)}>
              <span className="nav-mark" />{p.label}
            </button>
          ))}
        </nav>
        <div className="side-foot">
          <Pill kind={connected ? "ok" : "bad"}>{connected ? "MySQL connected" : health.loading ? "Connecting…" : "MySQL not connected"}</Pill>
          <div className="row"><span>Database</span><span className="val">{h?.database || health.data?.meta?.database || "—"}</span></div>
          <div className="row"><span>Access</span><span className="val">{h?.read_only_session ? "Read-only session" : "—"}</span></div>
          <div className="row"><span>Pipeline</span><span className="val">{pipe.text}</span></div>
        </div>
      </aside>
      <div className="main">
        <header className="topbar">
          <div>
            <div className="crumb">RetailPulse | Data Warehouse Monitoring</div>
            <h1>{current.title}</h1>
            <div className="crumb">{current.crumb}</div>
          </div>
          <div className="top-actions">
            <span className="updated">{stamp ? `Last updated ${fmtClock(stamp)} · auto-refresh on` : "Auto-refresh on"}</span>
            <button className="btn" onClick={() => setRefreshKey((k) => k + 1)}>Refresh</button>
          </div>
        </header>
        <main className="content">
          <current.Page refreshKey={refreshKey} onLoaded={setStamp} />
        </main>
      </div>
    </div>
  );
}
