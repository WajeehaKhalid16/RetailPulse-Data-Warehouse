import { useEffect, useMemo, useState } from "react";
import { Bar, BarChart, CartesianGrid, ComposedChart, Legend, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { C, DataTable, PageState, Panel, Pill, SERIES, axisProps, fmtCompact, fmtInt, fmtMoney, fmtPct, fmtTime, rowsToObjects, shortMonth, tooltipProps, useApi } from "../lib.jsx";

const AGES = ["0-17", "18-25", "26-35", "36-45", "46-50", "51-55", "55+"];

function QPanel({ entry, title, sub, children, style }) {
  const meta = !entry ? "not requested"
    : entry.status === "ready" ? `${entry.id} · ${fmtInt(entry.total_rows)} rows${entry.truncated ? ` (first ${entry.rows.length} shown)` : ""} · computed ${fmtTime(entry.computed_at)} in ${entry.duration_seconds}s`
    : entry.status === "error" ? `${entry.id} · failed` : `${entry.id} · ${entry.status}`;
  return (
    <Panel title={title} sub={sub} style={style} right={<span className="panel-sub">{meta}</span>}>
      {!entry || entry.status === "pending" || entry.status === "computing" ? (
        <div className="loading"><span className="spinner" />{entry?.status === "computing" ? "Running the query on MySQL…" : "Waiting to be computed…"}</div>
      ) : entry.status === "error" ? (
        <div className="empty">Not available — the query failed: {entry.message}</div>
      ) : entry.total_rows === 0 ? (
        <div className="empty">The query returned no rows for this database.</div>
      ) : children(rowsToObjects(entry))}
      {entry?.status === "ready" && entry.id === "Q20" ? <div className="foot-note">{entry.source}</div> : null}
    </Panel>
  );
}

function pivot(rows, rowKey, colKey, valueKey, order) {
  const map = new Map();
  const cols = new Set();
  rows.forEach((r) => {
    const k = r[rowKey];
    if (!map.has(k)) map.set(k, { [rowKey]: k });
    map.get(k)[r[colKey]] = (map.get(k)[r[colKey]] || 0) + (r[valueKey] || 0);
    cols.add(r[colKey]);
  });
  let out = [...map.values()];
  if (order) out = out.sort((a, b) => order.indexOf(a[rowKey]) - order.indexOf(b[rowKey]));
  return { data: out, series: [...cols] };
}

export default function Analytics({ refreshKey, onLoaded }) {
  const [force, setForce] = useState(0);
  const api = useApi("/api/analytics", 5000, refreshKey);
  const [category, setCategory] = useState("");
  useEffect(() => { if (api.fetchedAt) onLoaded(api.fetchedAt); }, [api.fetchedAt]);
  useEffect(() => { if (force) api.reload("/api/analytics?refresh=1"); }, [force]);
  return (
    <PageState api={api}>
      {(body) => {
        const d = body.data;
        const q = d.queries;
        return (
          <>
            <div className={`banner ${d.computing ? "" : "ok"}`}>
              {d.computing ? <Pill kind="warn">Computing {d.ready} / {d.total}</Pill> : <Pill kind="ok">{d.ready} / {d.total} queries ready</Pill>}
              <span>Results of the project's own statements in <span className="mono">{d.source_file}</span>, run read-only on <strong>{body.meta.database}</strong> and cached.</span>
              <span className="panel-sub">{d.oldest_computed_at ? `Oldest result computed ${fmtTime(d.oldest_computed_at)} · ` : ""}recomputed on request or after {Math.round(d.ttl_seconds / 60)} min</span>
              <button className="btn" disabled={d.computing} onClick={() => setForce((f) => f + 1)}>Recompute now</button>
            </div>

            <div className="grid cols-2">
              <QPanel entry={q.Q20} title="Quarterly sales by store" sub="Q20 · STORE_QUARTERLY_SALES">
                {(rows) => {
                  const { data, series } = pivot(rows, "year_quarter", "store_name", "total_sales");
                  return (
                    <ResponsiveContainer width="100%" height={300}>
                      <BarChart data={data} margin={{ top: 6, right: 8, left: 4, bottom: 0 }}>
                        <CartesianGrid stroke={C.grid} vertical={false} />
                        <XAxis dataKey="year_quarter" {...axisProps} />
                        <YAxis {...axisProps} tickFormatter={fmtCompact} width={54} />
                        <Tooltip {...tooltipProps} formatter={(v, n) => [fmtMoney(v), n]} />
                        <Legend wrapperStyle={{ fontSize: 12 }} />
                        {series.map((s, i) => <Bar key={s} dataKey={s} fill={SERIES[i % SERIES.length]} radius={[3, 3, 0, 0]} />)}
                      </BarChart>
                    </ResponsiveContainer>
                  );
                }}
              </QPanel>
              <QPanel entry={q.Q12} title="Store performance: quarterly growth" sub="Q12 · % change from the previous quarter (2010-Q4 is December 2010 only)">
                {(rows) => {
                  const { data, series } = pivot(rows.filter((r) => r.growth_percent !== null), "year_quarter", "store_name", "growth_percent");
                  return (
                    <ResponsiveContainer width="100%" height={300}>
                      <LineChart data={data} margin={{ top: 6, right: 12, left: 4, bottom: 0 }}>
                        <CartesianGrid stroke={C.grid} vertical={false} />
                        <XAxis dataKey="year_quarter" {...axisProps} />
                        <YAxis {...axisProps} tickFormatter={(v) => `${v}%`} width={54} />
                        <Tooltip {...tooltipProps} formatter={(v, n) => [fmtPct(v, 2), n]} />
                        <Legend wrapperStyle={{ fontSize: 12 }} />
                        {series.map((s, i) => <Line key={s} type="monotone" dataKey={s} stroke={SERIES[i % SERIES.length]} strokeWidth={2} dot={{ r: 3 }} />)}
                      </LineChart>
                    </ResponsiveContainer>
                  );
                }}
              </QPanel>
            </div>

            <QPanel entry={q.Q9} title="Monthly sales and growth by product category" sub="Q9 · bars: monthly sales, line: month-over-month growth % (December 2010 and December 2011 are partial months)">
              {(rows) => {
                const cats = [...new Set(rows.map((r) => r.product_category))];
                const cat = cats.includes(category) ? category : cats[0];
                const data = rows.filter((r) => r.product_category === cat).map((r) => ({ ...r, label: shortMonth(r) }));
                return (
                  <>
                    <div style={{ marginBottom: 10 }}>
                      <span className="panel-sub">Product category </span>
                      <select value={cat} onChange={(e) => setCategory(e.target.value)}>{cats.map((c) => <option key={c}>{c}</option>)}</select>
                    </div>
                    <ResponsiveContainer width="100%" height={300}>
                      <ComposedChart data={data} margin={{ top: 6, right: 8, left: 4, bottom: 0 }}>
                        <CartesianGrid stroke={C.grid} vertical={false} />
                        <XAxis dataKey="label" {...axisProps} />
                        <YAxis yAxisId="l" {...axisProps} tickFormatter={fmtCompact} width={54} />
                        <YAxis yAxisId="r" orientation="right" {...axisProps} tickFormatter={(v) => `${v}%`} width={54} />
                        <Tooltip {...tooltipProps} formatter={(v, n) => [n === "Growth %" ? fmtPct(v, 2) : fmtMoney(v), n]} />
                        <Legend wrapperStyle={{ fontSize: 12 }} />
                        <Bar yAxisId="l" dataKey="monthly_sales" name="Monthly sales" fill={C.purple} radius={[3, 3, 0, 0]} />
                        <Line yAxisId="r" type="monotone" dataKey="growth_percent" name="Growth %" stroke={C.pink} strokeWidth={2} dot={{ r: 3 }} connectNulls={false} />
                      </ComposedChart>
                    </ResponsiveContainer>
                  </>
                );
              }}
            </QPanel>

            <div className="grid cols-2">
              <QPanel entry={q.Q1} title="Product performance: top 5 products" sub="Q1 · by revenue, weekdays vs weekends (the data has no Saturday sales, so weekend = Sunday)">
                {(rows) => {
                  const seen = new Map();
                  rows.forEach((r) => seen.set(`${r.day_type}-${r.revenue_rank}`, r));
                  const list = [...seen.values()].sort((a, b) => (a.day_type === b.day_type ? a.revenue_rank - b.revenue_rank : a.day_type.localeCompare(b.day_type)));
                  return <DataTable rows={list} columns={[
                    { key: "day_type", label: "Day type" }, { key: "revenue_rank", label: "#", num: true },
                    { key: "product_name", label: "Product", render: (v, r) => <>{v} <span className="panel-sub mono">{r.product_id}</span></> },
                    { key: "total_revenue_for_day_type", label: "Revenue", num: true, render: (v) => fmtMoney(v) }]} />;
                }}
              </QPanel>
              <QPanel entry={q.Q14} title="Seasonal product sales" sub="Q14 · top 8 products by total sales, split by season">
                {(rows) => (
                  <ResponsiveContainer width="100%" height={330}>
                    <BarChart data={rows.slice(0, 8).map((r) => ({ ...r, label: String(r.product_name).slice(0, 26) }))} layout="vertical" margin={{ top: 0, right: 12, left: 0, bottom: 0 }}>
                      <CartesianGrid stroke={C.grid} horizontal={false} />
                      <XAxis type="number" {...axisProps} tickFormatter={fmtCompact} />
                      <YAxis type="category" dataKey="label" {...axisProps} width={180} tick={{ fill: C.axis, fontSize: 11 }} />
                      <Tooltip {...tooltipProps} formatter={(v, n) => [fmtMoney(v), n]} />
                      <Legend wrapperStyle={{ fontSize: 12 }} />
                      <Bar dataKey="spring_sales" name="Spring" stackId="s" fill={C.green} />
                      <Bar dataKey="summer_sales" name="Summer" stackId="s" fill={C.pink} />
                      <Bar dataKey="fall_sales" name="Fall" stackId="s" fill={C.lilac} />
                      <Bar dataKey="winter_sales" name="Winter" stackId="s" fill={C.purple} radius={[0, 3, 3, 0]} />
                    </BarChart>
                  </ResponsiveContainer>
                )}
              </QPanel>
            </div>

            <div className="grid cols-3">
              <QPanel entry={q.Q2} title="Purchase amount by age group and gender" sub="Q2 · summed over city categories">
                {(rows) => {
                  const { data, series } = pivot(rows, "age_group", "gender", "total_purchase_amount", AGES);
                  return (
                    <ResponsiveContainer width="100%" height={260}>
                      <BarChart data={data} margin={{ top: 6, right: 4, left: 0, bottom: 0 }}>
                        <CartesianGrid stroke={C.grid} vertical={false} />
                        <XAxis dataKey="age_group" {...axisProps} />
                        <YAxis {...axisProps} tickFormatter={fmtCompact} width={48} />
                        <Tooltip {...tooltipProps} formatter={(v, n) => [fmtMoney(v), n]} />
                        <Legend wrapperStyle={{ fontSize: 12 }} />
                        {series.sort().map((s, i) => <Bar key={s} dataKey={s} fill={i ? C.purple : C.pink} radius={[3, 3, 0, 0]} />)}
                      </BarChart>
                    </ResponsiveContainer>
                  );
                }}
              </QPanel>
              <QPanel entry={q.Q10} title="Weekday vs weekend sales by age group" sub="Q10 · complete loaded date range">
                {(rows) => (
                  <ResponsiveContainer width="100%" height={260}>
                    <BarChart data={rows} margin={{ top: 6, right: 4, left: 0, bottom: 0 }}>
                      <CartesianGrid stroke={C.grid} vertical={false} />
                      <XAxis dataKey="age_group" {...axisProps} />
                      <YAxis {...axisProps} tickFormatter={fmtCompact} width={48} />
                      <Tooltip {...tooltipProps} formatter={(v, n) => [fmtMoney(v), n]} />
                      <Legend wrapperStyle={{ fontSize: 12 }} />
                      <Bar dataKey="weekday_sales" name="Weekday" stackId="w" fill={C.purple} />
                      <Bar dataKey="weekend_sales" name="Weekend" stackId="w" fill={C.pink} radius={[3, 3, 0, 0]} />
                    </BarChart>
                  </ResponsiveContainer>
                )}
              </QPanel>
              <QPanel entry={q.Q7} title="Average purchase by years in city" sub="Q7 · average stored revenue per transaction">
                {(rows) => {
                  const { data, series } = pivot(rows, "stay_in_current_city_years", "gender", "average_purchase_amount", ["0", "1", "2", "3", "4+"]);
                  return (
                    <ResponsiveContainer width="100%" height={260}>
                      <BarChart data={data} margin={{ top: 6, right: 4, left: 0, bottom: 0 }}>
                        <CartesianGrid stroke={C.grid} vertical={false} />
                        <XAxis dataKey="stay_in_current_city_years" {...axisProps} />
                        <YAxis {...axisProps} width={40} />
                        <Tooltip {...tooltipProps} formatter={(v, n) => [fmtMoney(v), n]} />
                        <Legend wrapperStyle={{ fontSize: 12 }} />
                        {series.sort().map((s, i) => <Bar key={s} dataKey={s} fill={i ? C.purple : C.pink} radius={[3, 3, 0, 0]} />)}
                      </BarChart>
                    </ResponsiveContainer>
                  );
                }}
              </QPanel>
            </div>

            <div className="grid cols-2">
              <QPanel entry={q.Q4} title="Sales trend by quarter and gender" sub="Q4 · purchase amount per loaded quarter">
                {(rows) => {
                  const { data, series } = pivot(rows, "year_quarter", "gender", "total_purchase_amount");
                  return (
                    <ResponsiveContainer width="100%" height={270}>
                      <LineChart data={data} margin={{ top: 6, right: 12, left: 4, bottom: 0 }}>
                        <CartesianGrid stroke={C.grid} vertical={false} />
                        <XAxis dataKey="year_quarter" {...axisProps} />
                        <YAxis {...axisProps} tickFormatter={fmtCompact} width={54} />
                        <Tooltip {...tooltipProps} formatter={(v, n) => [fmtMoney(v), n]} />
                        <Legend wrapperStyle={{ fontSize: 12 }} />
                        {series.sort().map((s, i) => <Line key={s} type="monotone" dataKey={s} stroke={i ? C.purple : C.pink} strokeWidth={2} dot={{ r: 3 }} />)}
                      </LineChart>
                    </ResponsiveContainer>
                  );
                }}
              </QPanel>
              <QPanel entry={q.Q16} title="Products bought together" sub="Q16 · top 5 pairs by number of distinct shopping carts">
                {(rows) => <DataTable rows={rows} columns={[
                  { key: "product_1_name", label: "Product 1", render: (v, r) => <>{v} <span className="panel-sub mono">{r.product_1_id}</span></> },
                  { key: "product_2_name", label: "Product 2", render: (v, r) => <>{v} <span className="panel-sub mono">{r.product_2_id}</span></> },
                  { key: "carts_together", label: "Carts", num: true, render: (v) => fmtInt(v) }]} />}
              </QPanel>
            </div>

            <QPanel entry={q.Q19} title="High revenue spikes" sub="Q19 · days on which a product's revenue exceeded twice its own average daily revenue (largest 10 shown)">
              {(rows) => <DataTable rows={rows.slice(0, 10)} columns={[
                { key: "product_name", label: "Product", render: (v, r) => <>{v} <span className="panel-sub mono">{r.product_id}</span></> },
                { key: "spike_date", label: "Date" },
                { key: "daily_revenue", label: "Revenue that day", num: true, render: (v) => fmtMoney(v) },
                { key: "average_daily_revenue", label: "Average daily revenue", num: true, render: (v) => fmtMoney(v) },
                { key: "times_average", label: "× average", num: true, render: (v) => `${fmtMoney(v)}×` },
                { key: "days_sold", label: "Days sold", num: true, render: (v) => fmtInt(v) }]} />}
            </QPanel>
          </>
        );
      }}
    </PageState>
  );
}
