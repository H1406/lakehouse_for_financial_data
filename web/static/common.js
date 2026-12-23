// Small helpers shared by every page. Data only ever reaches the page as text (h() uses textContent); the one
// exception is report HTML, which the server renders from Markdown with raw HTML switched off.

export function h(tag, attrs = {}, ...children) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (v === null || v === undefined || v === false) continue;
    if (k.startsWith("on")) el.addEventListener(k.slice(2), v);
    else if (k === "class") el.className = v;
    else el.setAttribute(k, v === true ? "" : v);
  }
  el.append(...children.flat().filter((c) => c !== null && c !== undefined && c !== false));
  return el;
}

export async function api(path, body) {
  const r = await fetch(path, body === undefined ? {} : {
    method: "POST", body: JSON.stringify(body),
    headers: { "Content-Type": "application/json", "X-CSRF-Token": document.querySelector("meta[name=csrf]").content },
  });
  if (r.status === 401) { location.href = "/login"; throw new Error("Log in first."); }
  const data = await r.json().catch(() => ({ error: `The server answered ${r.status}.` }));
  if (!r.ok) throw new Error(data.request_id ? `${data.error} (id ${data.request_id.slice(0, 8)})` : data.error);
  return data;
}

const NA = "not reported";
const sign = (v) => (v > 0 ? "+" : v < 0 ? "−" : "");
export const fmt = {
  num: (v, d = 2) => (v === null || v === undefined ? NA : Number(v).toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d })),
  price: (v) => (v === null || v === undefined ? "–" : fmt.num(v, Math.abs(v) >= 1000 ? 0 : 2)),
  money: (v) => (v === null || v === undefined ? NA : `${v < 0 ? "−" : ""}$${fmt.num(Math.abs(v) / (Math.abs(v) >= 1e9 ? 1e9 : 1e6), Math.abs(v) >= 1e9 ? 2 : 0)}${Math.abs(v) >= 1e9 ? "B" : "M"}`),
  pct: (v) => (v === null || v === undefined ? NA : `${v < 0 ? "−" : ""}${fmt.num(Math.abs(v) * 100, 1)}%`),
  chg: (v, d = 1) => (v === null || v === undefined ? NA : `${sign(v)}${fmt.num(Math.abs(v) * 100, d)}%`),
  date: (s) => (s ? s.slice(0, 16).replace("T", " ") : "–"),
};
export const tone = (v) => (v > 0 ? "up" : v < 0 ? "down" : "");
export const state = (text, bad = false) => h("p", { class: bad ? "error" : "state", role: "status" }, text);

/** columns: [{label, key?, r?, wrap?, cell(row)}]; key makes the column sortable. */
export function grid(columns, rows, { empty = "Nothing here yet.", sort = null } = {}) {
  if (!rows.length) return state(empty);
  const table = h("table", { class: "grid" });
  let [key, desc] = sort || [null, true];
  const draw = () => {
    const data = key ? [...rows].sort((a, b) => {
      const [x, y] = [a[key], b[key]];
      if (x === null || y === null) return (x === null) - (y === null); // missing values always last
      return (x < y ? -1 : x > y ? 1 : 0) * (desc ? -1 : 1);
    }) : rows;
    table.replaceChildren(
      h("thead", {}, h("tr", {}, columns.map((c) => h("th", { class: c.r && "r", "aria-sort": c.key && c.key === key ? (desc ? "descending" : "ascending") : null },
        c.key ? h("button", { type: "button", onclick: () => { desc = key === c.key ? !desc : Boolean(c.r); key = c.key; draw(); } }, c.label + (c.key === key ? (desc ? " ↓" : " ↑") : "")) : c.label)))),
      h("tbody", {}, data.map((row) => h("tr", {}, columns.map((c) => h("td", { class: [c.r && "r", c.wrap && "wrap"].filter(Boolean).join(" ") || null }, c.cell(row)))))));
  };
  draw();
  return table;
}

// ---- agent reports, used by the terminal and the reports pages ----

const FOCUS = [["overview", "Overview"], ["growth", "Growth"], ["profitability", "Profitability"], ["balance_sheet", "Balance sheet"], ["market_risk", "Market risk"], ["question", "Your own question"]];
export const focusName = (f) => Object.fromEntries(FOCUS)[f] || f;

const WARN = {
  stopped: (d) => `The run was stopped by a limit (${String(d).replace("_", " ")}), so the report may be incomplete.`,
  missing_sections: (d) => `Sections the agent did not write: ${d.join(", ")}.`,
  ungrounded_citations: (d) => `Sources that were not in the evidence: ${d.join(", ")}. Do not trust the sentences citing them.`,
  uncited_numbers: (d) => `${d.length} passage(s) give a number without a source.`,
  unmatched_numbers: (d) => `Numbers not found in the data (underlined in the text): ${d.join(", ")}.`,
  advice_removed: (d) => `${d} sentence(s) that read like investment advice were removed.`,
  error: (d) => d,
};

export function votes(path) {
  const box = h("span", { class: "no-print" });
  const vote = (value, label) => h("button", { type: "button", "aria-label": label, onclick: async () => {
    await api(path, { value }); box.replaceChildren(h("span", { class: "muted" }, "Thanks, saved."));
  } }, value > 0 ? "👍" : "👎");
  box.append(vote(1, "Good answer"), " ", vote(-1, "Bad answer"));
  return box;
}

export function reportView(a, rerun) {
  const article = h("article", { class: "report" });
  article.innerHTML = a.report_html || ""; // server-sanitised, see render() in web/analyses.py
  const copy = h("button", { type: "button", onclick: async () => { await navigator.clipboard.writeText(a.report_md); copy.textContent = "Copied"; } }, "Copy");
  return h("div", {},
    h("div", { class: "actions" },
      a.status !== "done" && h("span", { class: "tag warn" }, a.status === "incomplete" ? "Incomplete" : a.status),
      h("span", { class: "muted" }, `${focusName(a.focus)}, ${fmt.date(a.created_at)}`),
      a.report_md && copy, a.report_md && h("a", { href: `/api/analyses/${a.id}/download` }, "Download .md"),
      a.report_md && h("button", { type: "button", onclick: () => print() }, "Print or save as PDF"),
      h("button", { type: "button", onclick: rerun }, "Run again"), a.report_md && votes(`/api/analyses/${a.id}/feedback`)),
    a.warnings.length ? h("div", { class: "notice", role: "note" }, h("strong", {}, "Check before you rely on this"),
      h("ul", {}, a.warnings.map((w) => h("li", {}, (WARN[w.kind] || String)(w.detail))))) : null,
    article);
}

/** Polls one report into `box` until it ends. Returns a function that stops watching (the job itself goes on). */
export function watchReport(id, box, onrerun) {
  let live = true;
  (async () => {
    while (live) {
      let a;
      try { a = await api(`/api/analyses/${id}`); } catch (e) { box.replaceChildren(state(e.message, true)); return; }
      if (!live) return;
      if (!["queued", "running"].includes(a.status)) { box.replaceChildren(reportView(a, () => startAnalysis(a.ticker, onrerun, { focus: a.focus, question: a.question, force: true }))); return; }
      box.replaceChildren(h("div", { "aria-live": "polite" }, h("p", {}, a.status === "queued" ? "Waiting for the report before this one…" : `Analysing ${a.ticker}. You can leave this page and come back.`),
        h("ol", { class: "steps" }, a.steps.map((s) => h("li", {}, s)))));
      await new Promise((r) => setTimeout(r, 2000));
    }
  })();
  return () => { live = false; };
}

/** Opens the focus dialog (or skips it when `preset` is given), starts the job and calls done(result). */
export function startAnalysis(ticker, done, preset = null) {
  const send = async (body) => done(await api("/api/analyses", { ticker, ...body }));
  if (preset) return send(preset).catch((e) => alert(e.message));
  const error = h("p", { class: "error", role: "alert", hidden: true });
  const question = h("textarea", { name: "question", maxlength: 500, rows: 3, hidden: true, "aria-label": "Your question" });
  const focus = h("select", { name: "focus", onchange: () => { question.hidden = focus.value !== "question"; question.required = !question.hidden; } }, FOCUS.map(([v, l]) => h("option", { value: v }, l)));
  const go = h("button", { class: "primary" }, "Analyse");
  const dialog = h("dialog", { onclose: () => dialog.remove() }, h("form", { onsubmit: async (e) => {
    e.preventDefault(); go.disabled = true; error.hidden = true;
    try { await send({ focus: focus.value, question: question.hidden ? null : question.value }); dialog.close(); } catch (x) { error.textContent = x.message; error.hidden = false; go.disabled = false; }
  } }, h("h2", {}, `Analyse ${ticker}`), h("label", {}, "Focus", focus), question, error,
    h("div", { class: "actions" }, h("button", { type: "button", onclick: () => dialog.close() }, "Cancel"), go)));
  document.body.append(dialog);
  dialog.showModal();
}

export async function analyseButton(ticker, done) {
  const b = h("button", { class: "primary", type: "button", onclick: () => startAnalysis(ticker, done) }, "Analyse with agent");
  const why = h("p", { class: "muted", hidden: true });
  api("/api/agent").then(({ blocked }) => { if (blocked) { b.disabled = true; why.textContent = blocked; why.hidden = false; } }).catch(() => {});
  return h("div", {}, b, why);
}

document.getElementById("theme")?.addEventListener("click", () => {
  const next = document.documentElement.dataset.theme === "dark" ? "light" : "dark";
  document.documentElement.dataset.theme = next;
  localStorage.setItem("theme", next);
  dispatchEvent(new Event("themechange"));
});
document.addEventListener("click", (e) => { for (const d of document.querySelectorAll("details.menu[open]")) if (!d.contains(e.target)) d.open = false; });
