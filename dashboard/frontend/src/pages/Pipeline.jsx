import { useEffect } from "react";
import { Item, Kpi, Meter, NA, PageState, Panel, Pill, PipelinePill, Tag, fmtInt, fmtMoney, fmtTime, useApi } from "../lib.jsx";

const FORM = { both: "Both forms (online first)", online: "Online form only", periodic: "Periodic groups only" };

export default function Pipeline({ refreshKey, onLoaded }) {
  const api = useApi("/api/pipeline", 3000, refreshKey);
  useEffect(() => { if (api.fetchedAt) onLoaded(api.fetchedAt); }, [api.fetchedAt]);
  return (
    <PageState api={api}>
      {(body) => {
        const db = body.data;
        const p = body.pipeline;
        const doc = p.available ? p.status : null;
        const snap = doc?.snapshot || null;
        const live = p.is_running;
        const src = doc ? <Tag kind={live ? "live" : "last"}>{live ? "live" : "last run"}</Tag> : null;
        const fromStatus = (v, fmt = fmtInt) => (doc && v !== undefined && v !== null ? <>{fmt(v)} {src}</> : NA);
        const dbTag = <Tag>database</Tag>;
        const modes = Object.fromEntries(db.facts_by_mode.map((m) => [m.sales_mode, m]));
        const st = db.staging;
        const buf = snap?.buffer;
        const cacheMode = doc ? doc.load_mode === "live_cache" : null;
        const cache = db.live_cache;
        return (
          <>
            <div className={`banner ${live ? "ok" : ""}`}>
              <PipelinePill pipeline={p} />
              <span>{p.message}</span>
              {doc ? <span className="panel-sub">Status written {fmtTime(p.written_at)} · run started {fmtTime(p.started_at)}</span> : null}
              {doc && !p.database_matches ? <Pill kind="warn">Status file is for database “{doc.database}”, not “{body.meta.database}”</Pill> : null}
            </div>

            <div className="grid kpis">
              <Kpi accent label="Processing mode" value={doc ? FORM[doc.form_mode] || doc.form_mode : null} note={doc ? (live ? "live" : "at the end of the last run") : "needs --status-file"} />
              <Kpi accent label="Arrival mode" value={doc ? (doc.arrival_mode === "peak" ? "Peak" : "Non-peak") : null}
                   note={doc ? `${doc.current_speed} transactions/second (peak ${doc.peak_speed}, non-peak ${doc.non_peak_speed})` : "needs --status-file"} />
              <Kpi label="Load mode" value={doc ? (cacheMode ? "Live Cache (bonus)" : "Direct load") : null}
                   note={doc ? (cacheMode ? "Live results wait in Live_Cache" : "Live results go straight to Fact_Sales") : "needs --status-file"} />
              <Kpi label="Records in Fact_Sales" value={fmtInt(db.total_facts)} note="database, current" />
            </div>

            <div className="grid cols-2">
              <Panel title="MESHJOIN" sub="Stream buffer, hash table H and join progress" right={src}>
                <Meter label="Stream buffer utilization" value={buf?.total} max={buf?.capacity}
                       right={buf ? `${fmtInt(buf.total)} / ${fmtInt(buf.capacity)}` : "Not available"} />
                {buf ? <div className="foot-note">Lanes — online {fmtInt(buf.online)} · periodic {fmtInt(buf.periodic)} · recovered {fmtInt(buf.recovered)}</div> : null}
                <div className="list" style={{ marginTop: 10 }}>
                  <Item label="Transactions currently in H">{fromStatus(snap?.records_in_h)}</Item>
                  <Item label="MESHJOIN iterations (rounds)">{fromStatus(snap?.rounds)}</Item>
                  <Item label="Transactions taken into H">{fromStatus(snap?.entered_h)}</Item>
                  <Item label="Facts loaded by this run">{fromStatus(snap?.facts_loaded)}</Item>
                  <Item label="Unmatched records">{doc ? fromStatus(snap?.unmatched) : <>{fmtInt(db.unmatched_log.rows)} <Tag>unmatched log file</Tag></>}</Item>
                  <Item label="Simulated hour">{doc ? <>{doc.hour_seconds} s {src}</> : NA}</Item>
                </div>
              </Panel>

              <Panel title="Total loaded into Fact_Sales" sub="By sales mode and processing mode" right={dbTag}>
                <div className="list">
                  {db.facts_by_mode.map((m) => (
                    <Item key={m.sales_mode} label={`${m.sales_mode} · ${m.processing_mode}`}>
                      {fmtInt(m.facts)} <span className="panel-sub">revenue {fmtMoney(m.revenue)}</span>
                    </Item>
                  ))}
                  {db.facts_by_mode.length === 0 ? <div className="empty">Fact_Sales is empty.</div> : null}
                  <Item label="Total">{fmtInt(db.total_facts)}</Item>
                  <Item label="Shed records still on disk">{fmtInt(db.shed.pending)} {dbTag}</Item>
                </div>
              </Panel>
            </div>

            <div className="grid cols-2">
              <Panel title="Live (online) processing" sub="OnlineThread → stream buffer → MESHJOIN">
                <div className="list">
                  <Item label="Online records sent to the buffer">{fromStatus(snap?.online_sent)}</Item>
                  <Item label="Skipped (already loaded, restart)">{fromStatus(snap?.online_skipped_loaded)}</Item>
                  <Item label="Online facts in Fact_Sales">{fmtInt(modes.Online?.facts ?? 0)} {dbTag}</Item>
                </div>
                <div className="panel-head" style={{ marginTop: 16, marginBottom: 6 }}>
                  <h2 className="panel-title" style={{ fontSize: 14 }}>Live Cache (optional bonus mode)</h2>
                  {cacheMode === null ? <Tag>mode unknown</Tag> : cacheMode ? <Pill kind="warn">Live Cache mode</Pill> : <Pill>Direct-load mode</Pill>}
                </div>
                <div className="list">
                  <Item label="Cache table">{cache.available ? <Pill kind="ok">Live_Cache present</Pill> : <span className="na">Not available in this database</span>}</Item>
                  <Item label="Records waiting in Live_Cache">{cache.available ? <>{fmtInt(cache.rows)} {dbTag}</> : NA}</Item>
                  <Item label="Records flushed into Fact_Sales">{cacheMode ? fromStatus(snap?.cache_flushed) : NA}</Item>
                  <Item label="Flush batches">{cacheMode ? fromStatus(snap?.cache_flush_batches) : NA}</Item>
                  <Item label="Cache status">
                    {!cache.available ? <span className="na">Not available</span>
                      : cache.rows > 0 ? <Pill kind="warn">Rows waiting for a non-peak flush</Pill> : <Pill kind="ok">Empty</Pill>}
                  </Item>
                </div>
              </Panel>

              <Panel title="Periodic (store) processing" sub="PeriodicThread: one group per simulated hour" right={dbTag}>
                <Meter blue label="Periodic groups released" value={st.released_groups} max={st.total_groups}
                       right={`${fmtInt(st.released_groups)} / ${fmtInt(st.total_groups)}`} />
                <Meter blue label="Staging rows released" value={st.released_rows} max={st.total_rows}
                       right={`${fmtInt(st.released_rows)} / ${fmtInt(st.total_rows)}`} />
                <div className="list" style={{ marginTop: 10 }}>
                  <Item label="Rows not yet released (waiting on disk)">{fmtInt(st.total_rows - st.released_rows)}</Item>
                  <Item label="Last group released at">{fmtTime(st.last_release) ?? NA}</Item>
                  <Item label="Periodic facts in Fact_Sales">{fmtInt(modes.Periodic?.facts ?? 0)}</Item>
                  <Item label="Shed in peak / recovered">{fmtInt(db.shed.shed_peak)} / {fmtInt(db.shed.recovered)}</Item>
                </div>
              </Panel>
            </div>
            <div className="foot-note">
              Tags: <Tag kind="live">live</Tag> current in-memory value from the running pipeline · <Tag kind="last">last run</Tag> value written when the
              pipeline last ran · <Tag>database</Tag> read from MySQL just now. The dashboard never starts or controls the pipeline.
            </div>
          </>
        );
      }}
    </PageState>
  );
}
