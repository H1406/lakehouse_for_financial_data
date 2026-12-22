import { api, fmt, focusName, grid, h, state, watchReport } from "/static/common.js";

const one = document.getElementById("report"), list = document.getElementById("list");
if (one) watchReport(one.dataset.id, one, (job) => { location.href = `/reports/${job.id}`; });
else try {
  list.replaceChildren(grid([
    { label: "Written", key: "created_at", cell: (r) => h("a", { href: `/reports/${r.id}` }, fmt.date(r.created_at)) },
    { label: "Company", key: "ticker", cell: (r) => r.ticker },
    { label: "Focus", key: "focus", wrap: true, cell: (r) => r.question || focusName(r.focus) },
    { label: "Status", key: "status", cell: (r) => h("span", { class: `tag ${{ done: "good", failed: "bad", incomplete: "warn" }[r.status] || ""}` }, r.status) },
    { label: "Warnings", key: "warnings", r: true, cell: (r) => String(r.warnings) },
    { label: "Seconds", key: "seconds", r: true, cell: (r) => (r.seconds === null ? "–" : fmt.num(r.seconds, 1)) },
    { label: "Cost", key: "cost_usd", r: true, cell: (r) => (r.cost_usd === null ? "–" : `$${fmt.num(r.cost_usd, 4)}`) },
  ], await api("/api/analyses"), { empty: "No reports yet. Open a company and choose “Analyse with agent”.", sort: ["created_at", true] }));
} catch (e) { list.replaceChildren(state(e.message, true)); }
