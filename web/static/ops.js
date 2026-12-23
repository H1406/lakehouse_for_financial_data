import { api, fmt, grid, h, state } from "/static/common.js";

const $ = (id) => document.getElementById(id);
const card = (label, value, note) => h("div", { class: "card" }, h("span", { class: "muted" }, label), h("strong", {}, value), h("span", { class: "muted" }, note || ""));

async function openIncident(id) {
  const body = h("div", {}, state("Loading…"));
  const dialog = h("dialog", { onclose: () => dialog.remove() }, body, h("div", { class: "actions" }, h("button", { type: "button", onclick: () => dialog.close() }, "Close")));
  document.body.append(dialog); dialog.showModal();
  const show = (i) => {
    const note = h("div"); if (i.note_html) note.innerHTML = i.note_html; else note.append(state(i.agent_diagnosis || "Not triaged yet."));
    const run = h("button", { type: "button", onclick: async () => { run.disabled = true; run.textContent = "Triage is running, up to a minute…"; try { show(await api(`/api/incidents/${id}/triage`, {})); } catch (e) { run.textContent = e.message; } } }, i.note_html ? "Triage again" : "Run triage");
    body.replaceChildren(h("h2", {}, `Incident ${i.id}: ${i.alert_name}`), h("p", { class: "muted" }, i.details?.summary || i.details?.exception || ""), note, run);
  };
  try { show(await api(`/api/incidents/${id}`)); } catch (e) { body.replaceChildren(state(e.message, true)); }
}

try {
  const [p, incidents] = await Promise.all([api("/api/health/pipeline"), api("/api/incidents")]);
  const open = incidents.filter((i) => !i.resolved_at).length;
  $("summary").replaceChildren(
    card("Open incidents", String(open), `${incidents.length} most recent shown`),
    card("Last dbt build", p.dbt.nodes ? `${p.dbt.nodes - p.dbt.failed} of ${p.dbt.nodes} passed` : "–", fmt.date(p.dbt.at)),
    card("LLM spend today", `$${fmt.num(p.llm.usd, 3)} of $${fmt.num(p.llm.max_usd)}`, `${p.llm.reports} of ${p.llm.max_reports} reports, ${p.llm.questions} of ${p.llm.max_questions} questions`),
    card("Agent", p.agent_blocked ? "Paused" : "Ready", p.agent_blocked));
  $("incidents").replaceChildren(grid([
    { label: "Detected", key: "detected_at", cell: (r) => fmt.date(r.detected_at) },
    { label: "Alert", key: "alert_name", cell: (r) => h("button", { class: "link", type: "button", onclick: () => openIncident(r.id) }, r.alert_name) },
    { label: "Severity", key: "severity", cell: (r) => r.severity },
    { label: "Triage", wrap: true, cell: (r) => (r.agent_diagnosis ? `${r.agent_diagnosis.slice(0, 180)}${r.agent_diagnosis.length > 180 ? "…" : ""}` : h("span", { class: "muted" }, "not triaged")) },
    { label: "Status", key: "resolved_at", cell: (r) => (r.resolved_at ? h("span", { class: "tag good" }, "resolved") : h("span", { class: "tag warn" }, "open")) },
  ], incidents, { empty: "No incidents." }));
  $("loads").replaceChildren(grid([{ label: "Source", cell: (r) => r.source }, { label: "Entity", cell: (r) => r.entity || "–" }, { label: "Last success", cell: (r) => fmt.date(r.last_success) }, { label: "Hours ago", r: true, cell: (r) => fmt.num(r.hours_ago, 1) }], p.loads));
  $("recon").replaceChildren(grid([{ label: "Checked", cell: (r) => fmt.date(r.checked_at) }, { label: "Entity", cell: (r) => r.entity }, { label: "Hop", cell: (r) => r.hop }, { label: "From", r: true, cell: (r) => fmt.num(r.count_from, 0) }, { label: "To", r: true, cell: (r) => fmt.num(r.count_to, 0) }, { label: "Missing", r: true, cell: (r) => fmt.num(r.missing, 0) }, { label: "Duplicates", r: true, cell: (r) => fmt.num(r.duplicates, 0) }, { label: "Status", cell: (r) => h("span", { class: `tag ${r.status === "ok" ? "good" : "bad"}` }, r.status) }], p.reconciliation));
} catch (e) { $("summary").replaceChildren(state(e.message, true)); }
