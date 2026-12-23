import { api, fmt, grid, h, startAnalysis, state, tone } from "/static/common.js";

const list = document.getElementById("list"), q = document.getElementById("q"), sector = document.getElementById("sector");
const NAMES = { revenue: "revenue", operating_income: "operating income", net_income: "net income", eps_diluted: "diluted EPS", total_assets: "total assets", total_liabilities: "total liabilities", stockholders_equity: "equity" };
let rows = [];
const columns = [
  { label: "Company", key: "name", cell: (r) => [h("a", { href: `/chart/${r.ticker}` }, r.name), " ", h("span", { class: "muted" }, r.ticker)] },
  { label: "Sector", key: "sector", cell: (r) => r.sector },
  { label: "Periods", key: "quarters", r: true, cell: (r) => h("span", { title: `${r.first_period} to ${r.last_period}` }, `${r.quarters} Q, ${r.full_years} FY`) },
  { label: "Latest period", key: "period_end", cell: (r) => [r.last_period, h("br"), h("span", { class: "muted", title: `Period ended ${r.period_end}` }, `filed ${r.filed_date}`)] },
  { label: "Revenue", key: "revenue", r: true, cell: (r) => fmt.money(r.revenue) },
  { label: "YoY", key: "revenue_yoy", r: true, cell: (r) => h("span", { class: tone(r.revenue_yoy) }, fmt.chg(r.revenue_yoy)) },
  { label: "Net margin", key: "net_margin", r: true, cell: (r) => fmt.pct(r.net_margin) },
  { label: "Coverage", cell: (r) => (r.missing_figures.length ? h("span", { class: "tag warn" }, `${r.missing_figures.map((m) => NAMES[m]).join(", ")} not reported`) : "Full") },
  { label: "Last report", key: "report_at", cell: (r) => (r.report_id ? h("a", { href: `/reports/${r.report_id}` }, fmt.date(r.report_at)) : h("span", { class: "muted" }, "never")) },
  { label: "", cell: (r) => h("button", { type: "button", onclick: () => startAnalysis(r.ticker, () => { location.href = `/chart/${r.ticker}#report`; }) }, "Analyse") },
];
function draw() {
  const t = q.value.trim().toLowerCase();
  list.replaceChildren(grid(columns, rows.filter((r) => (!sector.value || r.sector === sector.value) && (!t || `${r.name} ${r.ticker}`.toLowerCase().includes(t))), { empty: "No company matches.", sort: ["name", false] }));
}
q.addEventListener("input", draw); sector.addEventListener("change", draw);
try {
  rows = await api("/api/companies");
  sector.append(...[...new Set(rows.map((r) => r.sector))].sort().map((s) => h("option", {}, s)));
  draw();
} catch (e) { list.replaceChildren(state(e.message, true)); }
