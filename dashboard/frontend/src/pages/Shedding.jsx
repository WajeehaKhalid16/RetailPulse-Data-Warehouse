import { useEffect } from "react";
import { Area, Bar, BarChart, CartesianGrid, Cell, ComposedChart, Legend, Line, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { C, Item, Kpi, NA, PageState, Panel, PipelinePill, axisProps, fmtCompact, fmtInt, fmtPct, fmtTime, tooltipProps, useApi } from "../lib.jsx";

export default function Shedding({ refreshKey, onLoaded }) {
  const api = useApi("/api/shedding", 10000, refreshKey);
  useEffect(() => { if (api.fetchedAt) onLoaded(api.fetchedAt); }, [api.fetchedAt]);
  return (
    <PageState api={api}>
      {(body) => {
        const d = body.data;
        const s = d.summary;
        const groups = d.by_group.map((g) => ({ ...g, admitted: g.group_rows - g.shed_rows, label: `${g.release_group}` }));
        const timeline = d.timeline.map((t) => ({ ...t, label: t.minute.slice(11) }));
        const compare = [{ name: "Shed (peak)", value: s.shed_peak, fill: C.pink }, { name: "Shed (non-peak)", value: s.shed_non_peak, fill: C.mauve },
          { name: "Recovered", value: s.recovered, fill: C.green }, { name: "Pending", value: s.pending, fill: C.red }];
        return (
          <>
            <div className="grid kpis">
              <Kpi accent label="Total records shed" value={fmtInt(s.total)} note="rows in shed_table" />
              <Kpi label="Records recovered" value={fmtInt(s.recovered)} note={s.total ? `${fmtPct((s.recovered / s.total) * 100)} of shed` : ""} />
              <Kpi label="Pending recovery" value={fmtInt(s.pending)} note={s.pending === 0 ? "nothing waiting on the shed disk" : "recovered in non-peak mode"} />
              <Kpi label="Shed in peak mode" value={fmtInt(s.shed_peak)} note="periodic records only" />
              <Kpi label="Shed in non-peak mode" value={fmtInt(s.shed_non_peak)} note="0 expected by design" />
            </div>

            <div className="grid cols-2-1">
              <Panel title="Shed and recovered per periodic group" sub="Each of the 48 hourly groups: rows admitted directly vs rows shed to disk">
                {groups.length === 0 ? <div className="empty">No periodic staging rows.</div> : (
                  <ResponsiveContainer width="100%" height={300}>
                    <BarChart data={groups} margin={{ top: 6, right: 8, left: 4, bottom: 0 }}>
                      <CartesianGrid stroke={C.grid} vertical={false} />
                      <XAxis dataKey="label" {...axisProps} interval={3} />
                      <YAxis {...axisProps} tickFormatter={fmtCompact} width={48} />
                      <Tooltip {...tooltipProps} labelFormatter={(l) => `Periodic group ${l}`} formatter={(v, n) => [fmtInt(v), n]} />
                      <Legend wrapperStyle={{ fontSize: 12.5 }} />
                      <Bar dataKey="admitted" name="Admitted directly" stackId="g" fill={C.purple} />
                      <Bar dataKey="shed_rows" name="Shed to disk" stackId="g" fill={C.pink} radius={[3, 3, 0, 0]} />
                    </BarChart>
                  </ResponsiveContainer>
                )}
              </Panel>
              <Panel title="Shed vs recovered" sub="Totals from shed_table">
                <ResponsiveContainer width="100%" height={300}>
                  <BarChart data={compare} margin={{ top: 6, right: 8, left: 4, bottom: 0 }}>
                    <CartesianGrid stroke={C.grid} vertical={false} />
                    <XAxis dataKey="name" {...axisProps} interval={0} tick={{ fill: C.axis, fontSize: 10.5 }} />
                    <YAxis {...axisProps} tickFormatter={fmtCompact} width={48} />
                    <Tooltip {...tooltipProps} formatter={(v) => [fmtInt(v), "Records"]} />
                    <Bar dataKey="value" radius={[4, 4, 0, 0]}>
                      {compare.map((c) => <Cell key={c.name} fill={c.fill} />)}
                    </Bar>
                  </BarChart>
                </ResponsiveContainer>
              </Panel>
            </div>

            <Panel title="Peak shedding and non-peak recovery activity" sub="Records per minute by shed_time and recovered_time (as stored by the pipeline); line = records waiting on the shed disk">
              {timeline.length === 0 ? <div className="empty">No shedding has been recorded in this database.</div> : (
                <ResponsiveContainer width="100%" height={320}>
                  <ComposedChart data={timeline} margin={{ top: 6, right: 8, left: 4, bottom: 0 }}>
                    <CartesianGrid stroke={C.grid} vertical={false} />
                    <XAxis dataKey="label" {...axisProps} minTickGap={28} />
                    <YAxis yAxisId="l" {...axisProps} tickFormatter={fmtCompact} width={48} />
                    <YAxis yAxisId="r" orientation="right" {...axisProps} tickFormatter={fmtCompact} width={48} />
                    <Tooltip {...tooltipProps} labelFormatter={(l, p) => p?.[0]?.payload?.minute || l} formatter={(v, n) => [fmtInt(v), n]} />
                    <Legend wrapperStyle={{ fontSize: 12.5 }} />
                    <Area yAxisId="r" type="monotone" dataKey="pending" name="Waiting on shed disk" stroke={C.mauve} fill="rgba(183,155,196,0.18)" strokeWidth={1.5} dot={false} />
                    <Bar yAxisId="l" dataKey="shed" name="Shed (peak)" fill={C.pink} />
                    <Bar yAxisId="l" dataKey="recovered" name="Recovered (non-peak)" fill={C.green} />
                    <Line yAxisId="r" type="monotone" dataKey="recovered_total" name="Recovered (cumulative)" stroke={C.orchid} strokeWidth={1.5} dot={false} />
                  </ComposedChart>
                </ResponsiveContainer>
              )}
            </Panel>

            <Panel title="Activity window" sub={`Computed ${fmtTime(body.meta.computed_at)} · ${d.note}`} right={<PipelinePill pipeline={body.pipeline} />}>
              <div className="grid cols-2">
                <div className="list">
                  <Item label="First record shed">{fmtTime(s.first_shed) ?? NA}</Item>
                  <Item label="Last record shed">{fmtTime(s.last_shed) ?? NA}</Item>
                </div>
                <div className="list">
                  <Item label="First record recovered">{fmtTime(s.first_recovered) ?? NA}</Item>
                  <Item label="Last record recovered">{fmtTime(s.last_recovered) ?? NA}</Item>
                </div>
              </div>
            </Panel>
          </>
        );
      }}
    </PageState>
  );
}
