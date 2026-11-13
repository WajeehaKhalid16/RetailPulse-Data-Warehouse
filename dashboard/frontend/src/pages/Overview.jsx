import { useEffect } from "react";
import { Bar, BarChart, CartesianGrid, Cell, Legend, Pie, PieChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { C, Item, Kpi, NA, PageState, Panel, Pill, PipelinePill, axisProps, fmtCompact, fmtInt, fmtMoney, fmtPct, fmtTime, shortMonth, tooltipProps, useApi } from "../lib.jsx";

export default function Overview({ refreshKey, onLoaded }) {
  const api = useApi("/api/overview", 10000, refreshKey);
  useEffect(() => { if (api.fetchedAt) onLoaded(api.fetchedAt); }, [api.fetchedAt]);
  return (
    <PageState api={api}>
      {(body) => {
        const d = body.data;
        const k = d.kpis;
        const split = [
          { name: "Online (near real time)", value: k.online_facts, color: C.pink },
          { name: "Periodic (store, hourly)", value: k.periodic_facts, color: C.purple },
        ];
        const months = d.revenue_by_month.map((r) => ({ ...r, label: shortMonth(r) }));
        const top = d.top_products.map((p) => ({ ...p, label: `${p.product_id} · ${p.product_name}`.slice(0, 38) }));
        const cache = d.live_cache;
        return (
          <>
            <div className="grid kpis">
              <Kpi accent label="Fact sales records" value={fmtInt(k.facts)} note={`${fmtInt(k.carts)} shopping carts`} />
              <Kpi accent label="Total revenue" value={fmtMoney(k.revenue)} note="SUM of stored Fact_Sales.revenue" />
              <Kpi label="Online sales records" value={fmtInt(k.online_facts)} note={fmtPct((k.online_facts / k.facts) * 100) || ""} />
              <Kpi label="Periodic sales records" value={fmtInt(k.periodic_facts)} note={fmtPct((k.periodic_facts / k.facts) * 100) || ""} />
              <Kpi label="Customers" value={fmtInt(k.customers)} note="Dim_Customer" />
              <Kpi label="Products" value={fmtInt(k.products)} note="Dim_Product" />
              <Kpi label="Stores" value={fmtInt(k.stores)} note={`${fmtInt(k.suppliers)} suppliers`} />
            </div>

            <div className="grid cols-2-1">
              <Panel title="Revenue over time" sub={`Monthly revenue by sales mode · ${d.date_range.first_date || "?"} to ${d.date_range.last_date || "?"}`}>
                <ResponsiveContainer width="100%" height={300}>
                  <BarChart data={months} margin={{ top: 6, right: 8, left: 4, bottom: 0 }}>
                    <CartesianGrid stroke={C.grid} vertical={false} />
                    <XAxis dataKey="label" {...axisProps} />
                    <YAxis {...axisProps} tickFormatter={fmtCompact} width={54} />
                    <Tooltip {...tooltipProps} formatter={(v, n) => [fmtMoney(v), n]} />
                    <Legend wrapperStyle={{ fontSize: 12.5, color: C.axis }} />
                    <Bar dataKey="online_revenue" name="Online" stackId="r" fill={C.pink} />
                    <Bar dataKey="periodic_revenue" name="Periodic" stackId="r" fill={C.purple} radius={[3, 3, 0, 0]} />
                  </BarChart>
                </ResponsiveContainer>
              </Panel>
              <Panel title="Online vs periodic" sub="Fact_Sales records by sales mode">
                <ResponsiveContainer width="100%" height={230}>
                  <PieChart>
                    <Pie data={split} dataKey="value" nameKey="name" innerRadius={62} outerRadius={96} paddingAngle={2} stroke="none">
                      {split.map((s) => <Cell key={s.name} fill={s.color} />)}
                    </Pie>
                    <Tooltip {...tooltipProps} formatter={(v, n) => [fmtInt(v), n]} />
                  </PieChart>
                </ResponsiveContainer>
                <div className="list">
                  {split.map((s) => (
                    <Item key={s.name} label={<><i style={{ display: "inline-block", width: 10, height: 10, borderRadius: 2, background: s.color, marginRight: 8 }} />{s.name}</>}>
                      {fmtInt(s.value)} <span className="panel-sub">{fmtPct((s.value / k.facts) * 100)}</span>
                    </Item>
                  ))}
                </div>
              </Panel>
            </div>

            <div className="grid cols-2">
              <Panel title="Sales by store" sub="Revenue per store (Dim_Store)">
                <ResponsiveContainer width="100%" height={280}>
                  <BarChart data={d.sales_by_store} margin={{ top: 6, right: 8, left: 4, bottom: 0 }}>
                    <CartesianGrid stroke={C.grid} vertical={false} />
                    <XAxis dataKey="store_name" {...axisProps} interval={0} tick={{ fill: C.axis, fontSize: 11 }} />
                    <YAxis {...axisProps} tickFormatter={fmtCompact} width={54} />
                    <Tooltip {...tooltipProps} formatter={(v, n, p) => [n === "Revenue" ? fmtMoney(v) : fmtInt(v), n]} />
                    <Bar dataKey="revenue" name="Revenue" radius={[4, 4, 0, 0]}>
                      {d.sales_by_store.map((s) => <Cell key={s.store_id} fill={s.store_id === 1 ? C.pink : C.purple} />)}
                    </Bar>
                  </BarChart>
                </ResponsiveContainer>
                <div className="legend-row"><span><i style={{ background: C.pink }} />Online store</span><span><i style={{ background: C.purple }} />Physical stores</span></div>
              </Panel>
              <Panel title="Top-performing products" sub="Top 10 by revenue">
                <ResponsiveContainer width="100%" height={300}>
                  <BarChart data={top} layout="vertical" margin={{ top: 0, right: 16, left: 0, bottom: 0 }}>
                    <CartesianGrid stroke={C.grid} horizontal={false} />
                    <XAxis type="number" {...axisProps} tickFormatter={fmtCompact} />
                    <YAxis type="category" dataKey="label" {...axisProps} width={230} tick={{ fill: C.axis, fontSize: 11 }} />
                    <Tooltip {...tooltipProps} formatter={(v) => [fmtMoney(v), "Revenue"]} />
                    <Bar dataKey="revenue" fill={C.pink} radius={[0, 4, 4, 0]} barSize={14} />
                  </BarChart>
                </ResponsiveContainer>
              </Panel>
            </div>

            <Panel title="Pipeline health" sub={`Database values computed ${fmtTime(body.meta.computed_at)}`}>
              <div className="grid cols-2">
                <div className="list">
                  <Item label="Database connection"><Pill kind="ok">Connected · {body.meta.database} · read-only</Pill></Item>
                  <Item label="Pipeline status"><PipelinePill pipeline={body.pipeline} /></Item>
                  <Item label="Pipeline status source">
                    <span className="panel-sub">{body.pipeline.available ? `status file, updated ${fmtTime(body.pipeline.written_at)}` : "no status file (pipeline not started with --status-file)"}</span>
                  </Item>
                </div>
                <div className="list">
                  <Item label="Live Cache">
                    {cache.available ? <Pill kind={cache.rows > 0 ? "warn" : "ok"}>{fmtInt(cache.rows)} rows waiting</Pill> : <span className="na">Not available · direct-load schema</span>}
                  </Item>
                  <Item label="Pending shed records">{fmtInt(d.shed.pending) ?? NA}</Item>
                  <Item label="Recovered shed records">{fmtInt(d.shed.recovered) ?? NA} <span className="panel-sub">of {fmtInt(d.shed.total)} shed</span></Item>
                </div>
              </div>
            </Panel>
          </>
        );
      }}
    </PageState>
  );
}
