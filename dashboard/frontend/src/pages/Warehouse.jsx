import { useEffect } from "react";
import { DataTable, Kpi, NA, PageState, Panel, Pill, fmtBytes, fmtInt, fmtTime, useApi } from "../lib.jsx";

const POS = {
  Dim_Customer: { x: 40, y: 30 }, Dim_Product: { x: 700, y: 30 },
  Dim_Store: { x: 40, y: 300 }, Dim_Supplier: { x: 700, y: 300 }, Dim_Time: { x: 370, y: 392 },
  Fact_Sales: { x: 370, y: 120 },
};
const W = 220, H = 96;
const KEY = { Dim_Customer: "customer_key", Dim_Product: "product_key", Dim_Store: "store_key", Dim_Supplier: "supplier_key", Dim_Time: "time_key" };

function Box({ t, fact }) {
  const p = POS[t.name];
  const h = fact ? 190 : H;
  const cols = t.columns.filter((c) => (fact ? true : c.key !== "PRI")).slice(0, fact ? 8 : 3).map((c) => c.name);
  return (
    <g transform={`translate(${p.x},${p.y})`}>
      <rect width={W} height={h} rx="10" fill={fact ? "#FFF0F7" : "#FFFFFF"} stroke={fact ? "#DB2777" : "#D8C4F5"} strokeWidth={fact ? 1.6 : 1.2} />
      <rect width={W} height="30" rx="10" fill={fact ? "#DB2777" : "#EDE4FF"} />
      <rect y="20" width={W} height="10" fill={fact ? "#DB2777" : "#EDE4FF"} />
      <text x="12" y="20" fill={fact ? "#FFFFFF" : "#2E1A3B"} fontSize="13" fontWeight="700">{t.name}</text>
      <text x={W - 12} y="20" textAnchor="end" fill={fact ? "#FFFFFF" : "#7C3AED"} fontSize="12" fontWeight="700">{t.available ? fmtInt(t.rows) : "n/a"}</text>
      <text x="12" y="48" fill="#DB2777" fontSize="11.5" fontWeight="600">{fact ? "PK sales_key" : `PK ${KEY[t.name]}`}</text>
      {cols.filter((c) => c !== "sales_key").slice(0, fact ? 8 : 3).map((c, i) => (
        <text key={c} x="12" y={66 + i * 16} fill={c.endsWith("_key") ? "#2E1A3B" : "#8E6F9C"} fontSize="11.5">{c.endsWith("_key") && fact ? `FK ${c}` : c}</text>
      ))}
    </g>
  );
}

function StarSchema({ tables, relationships }) {
  const byName = Object.fromEntries(tables.map((t) => [t.name, t]));
  const fact = byName.Fact_Sales;
  const fp = POS.Fact_Sales;
  const fks = relationships.filter((r) => r.from_table === "fact_sales");
  const linked = new Set(fks.map((r) => r.to_table));
  return (
    <svg className="schema-svg" viewBox="0 0 960 500" width="100%" role="img" aria-label="Star schema">
      {Object.keys(KEY).map((name) => {
        const p = POS[name];
        const ok = linked.has(name.toLowerCase());
        const x1 = name === "Dim_Time" ? fp.x + W / 2 : p.x < fp.x ? fp.x : fp.x + W;
        const y1 = name === "Dim_Time" ? fp.y + 190 : fp.y + 95;
        const x2 = name === "Dim_Time" ? p.x + W / 2 : p.x < fp.x ? p.x + W : p.x;
        const y2 = name === "Dim_Time" ? p.y : p.y + H / 2;
        return (
          <g key={name}>
            <line x1={x1} y1={y1} x2={x2} y2={y2} stroke={ok ? "#8B5CF6" : "#E5484D"} strokeWidth="1.6" strokeDasharray={ok ? "" : "5 4"} />
            <circle cx={x2} cy={y2} r="4" fill={ok ? "#8B5CF6" : "#E5484D"} />
            <text x={(x1 + x2) / 2} y={(y1 + y2) / 2 - 7} textAnchor="middle" fill="#8E6F9C" fontSize="11">{KEY[name]} · n : 1</text>
          </g>
        );
      })}
      {Object.keys(KEY).map((name) => (byName[name] ? <Box key={name} t={byName[name]} /> : null))}
      {fact ? <Box t={fact} fact /> : null}
    </svg>
  );
}

export default function Warehouse({ refreshKey, onLoaded }) {
  const api = useApi("/api/warehouse", 30000, refreshKey);
  useEffect(() => { if (api.fetchedAt) onLoaded(api.fetchedAt); }, [api.fetchedAt]);
  return (
    <PageState api={api}>
      {(body) => {
        const d = body.data;
        const star = d.tables.filter((t) => t.role === "fact" || t.role === "dimension");
        const factFks = d.relationships.filter((r) => r.from_table === "fact_sales");
        return (
          <>
            <div className="grid kpis">
              {d.tables.filter((t) => t.role === "fact" || t.role === "dimension" || t.name === "Live_Cache").map((t) => (
                <Kpi key={t.name} accent={t.role === "fact"} label={t.name} value={t.available ? fmtInt(t.rows) : null}
                     note={t.available ? `${t.role} · ${fmtBytes(t.size_bytes)}` : "table not present in this database"} />
              ))}
            </div>

            <Panel title="Star schema" sub="Fact_Sales in the centre; each dimension is joined through its surrogate key (row counts are live)"
                   right={<Pill kind={factFks.length === 5 && d.facts_without_a_dimension === 0 ? "ok" : "bad"}>
                     {factFks.length} of 5 foreign keys · {fmtInt(d.facts_without_a_dimension)} facts without a dimension row</Pill>}>
              <StarSchema tables={d.tables} relationships={d.relationships} />
            </Panel>

            <div className="grid cols-2">
              <Panel title="Table statistics" sub={`Exact COUNT(*) per table · computed ${fmtTime(body.meta.computed_at)}`}>
                <DataTable
                  columns={[
                    { key: "name", label: "Table", render: (v) => <span className="mono">{v}</span> },
                    { key: "role", label: "Role" },
                    { key: "rows", label: "Rows", num: true, render: (v, r) => (r.available ? fmtInt(v) : NA) },
                    { key: "columns", label: "Columns", num: true, render: (v, r) => (r.available ? v.length : NA) },
                    { key: "size_bytes", label: "Size", num: true, render: (v, r) => (r.available ? fmtBytes(v) : NA) },
                  ]}
                  rows={d.tables}
                />
                <div className="foot-note">View STORE_QUARTERLY_SALES (Q20): {d.view_store_quarterly_sales ? "present" : "not present in this database"}.</div>
              </Panel>
              <Panel title="Relationships" sub="Foreign keys declared in the database (information_schema)">
                <DataTable
                  columns={[
                    { key: "from_table", label: "From", render: (v, r) => <span className="mono">{v}.{r.from_column}</span> },
                    { key: "to_table", label: "References", render: (v, r) => <span className="mono">{v}.{r.to_column}</span> },
                    { key: "constraint_name", label: "Constraint", render: (v) => <span className="mono">{v}</span> },
                  ]}
                  rows={d.relationships}
                  empty="No foreign keys found."
                />
              </Panel>
            </div>
          </>
        );
      }}
    </PageState>
  );
}
