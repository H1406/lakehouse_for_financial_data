import { AreaSeries, CandlestickSeries, HistogramSeries, LineSeries, createChart, createSeriesMarkers } from "/static/vendor/lightweight-charts-5.4.0.mjs";
import { analyseButton, api, fmt, grid, h, state, tone, votes, watchReport } from "/static/common.js";

const $ = (id) => document.getElementById(id);
const app = $("app");
const INTERVALS = ["1m", "5m", "15m", "1h", "1D", "1W", "1M"];
const RANGES = { "1M": 1, "3M": 3, "6M": 6, YTD: "ytd", "1Y": 12, "5Y": 60, All: null };
const saved = JSON.parse(localStorage.getItem("chart") || "{}");
const st = { ticker: app.dataset.ticker, interval: saved.interval || "1D", range: saved.range || "1Y", symbols: [], data: null, stopReport: null };
const symbol = () => st.symbols.find((s) => s.ticker === st.ticker);
const css = (name) => getComputedStyle(document.documentElement).getPropertyValue(name).trim();
const persist = () => localStorage.setItem("chart", JSON.stringify({ interval: st.interval, range: st.range }));

// ---- chart ----
let chart, price, markers;
function build() {
  chart?.remove();
  chart = createChart($("chart"), {
    autoSize: true,
    layout: { background: { color: css("--bg") }, textColor: css("--muted"), attributionLogo: false, panes: { separatorColor: css("--line") } }, // credited in the footer
    grid: { vertLines: { color: css("--line") + "66" }, horzLines: { color: css("--line") + "66" } },
    rightPriceScale: { borderColor: css("--line") }, crosshair: { mode: 0 },
    timeScale: { borderColor: css("--line"), timeVisible: !["1D", "1W", "1M"].includes(st.interval) },
  });
  chart.subscribeCrosshairMove((p) => legend(p.time === undefined ? null : p.time));
  chart.subscribeClick((p) => { const e = p.time && st.events?.find((x) => x.kind === "F" && x.time === p.hoveredObjectId); if (e) location.href = `/documents/${e.doc_id}`; });
}

function legend(time) {
  const bars = st.data?.bars || [];
  const i = time === null ? bars.length - 1 : bars.findIndex((b) => b.time === time);
  if (i < 0) { $("ohlc").replaceChildren(); return; }
  const b = bars[i], prev = bars[i - 1];
  const change = prev ? b.close / prev.close - 1 : null;
  $("ohlc").replaceChildren(`O ${fmt.price(b.open)}  H ${fmt.price(b.high)}  L ${fmt.price(b.low)}  C ${fmt.price(b.close)}  `,
    change === null ? "" : h("span", { class: tone(change) }, fmt.chg(change, 2)), i === bars.length - 1 && st.data.last_bar_unfinished ? "  (unfinished)" : "");
  $("sma-legend").replaceChildren(...[...document.querySelectorAll("[data-sma]:checked")].map((c) => {
    const point = st.data.sma[c.dataset.sma].find((p) => p.time === b.time);
    return point ? h("span", { "data-n": c.dataset.sma }, `SMA ${c.dataset.sma} ${fmt.price(point.value)}`) : null;
  }).filter(Boolean));
}

async function draw() {
  const want = `${st.ticker}|${st.interval}`;
  st.want = want;
  $("chart-state").textContent = "Loading chart…"; $("chart-state").hidden = false;
  const daily = ["1D", "1W", "1M"].includes(st.interval);
  let data, events = [], pane = null;
  try {
    [data, events, pane] = await Promise.all([
      api(`/api/bars/${st.ticker}?interval=${st.interval}&adjusted=${$("adjusted").checked}`),
      $("markers").checked && st.interval === "1D" ? api(`/api/events/${st.ticker}`) : [],
      $("pane").value && st.interval === "1D" ? api(`/api/panes/${st.ticker}?name=${$("pane").value}`) : null]);
  } catch (e) { $("chart-state").textContent = e.message; return; }
  if (st.want !== want) return; // a newer click won
  Object.assign(st, { data, events });
  build();
  const [up, down] = [css("--up"), css("--down")];
  const kind = $("style").value;
  if (kind === "candles") {
    price = chart.addSeries(CandlestickSeries, { upColor: up, downColor: down, wickUpColor: up, wickDownColor: down, borderVisible: false });
    price.setData(data.bars);
  } else {
    price = chart.addSeries(kind === "line" ? LineSeries : AreaSeries, kind === "line" ? { color: css("--accent"), lineWidth: 2 } : { lineColor: css("--accent"), topColor: css("--accent") + "55", bottomColor: css("--accent") + "00", lineWidth: 2 });
    price.setData(data.bars.map((b) => ({ time: b.time, value: b.close })));
  }
  for (const c of document.querySelectorAll("[data-sma]:checked")) {
    chart.addSeries(LineSeries, { color: css(`--sma${c.dataset.sma}`), lineWidth: 1, priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false }).setData(data.sma[c.dataset.sma]);
  }
  chart.addSeries(HistogramSeries, { priceFormat: { type: "volume" }, priceLineVisible: false, lastValueVisible: false }, 1)
    .setData(data.bars.map((b, i) => ({ time: b.time, value: b.volume, color: (i && b.close < data.bars[i - 1].close ? down : up) + "99" })));
  if (pane) {
    const times = new Set(data.bars.map((b) => b.time));
    Object.entries(pane.series).forEach(([name, points], i) => chart.addSeries(LineSeries, { color: css(i ? "--sma50" : "--accent"), lineWidth: 1, title: { vol_20d: "20d vol", vol_60d: "60d vol", drawdown: "Drawdown" }[name], priceLineVisible: false, priceFormat: { type: "custom", minMove: 0.001, formatter: (v) => fmt.pct(v) } }, 2)
      .setData(points.filter((p) => times.has(p.time))));
  }
  const heights = pane ? [6, 1, 2] : [5, 1];
  chart.panes().forEach((p, i) => p.setStretchFactor(heights[i]));
  const days = new Set(data.bars.map((b) => b.time));
  markers = createSeriesMarkers(price, events.filter((e) => days.has(e.time)).map((e) => ({
    time: e.time, id: e.time, text: e.kind, position: e.kind === "V" ? "aboveBar" : "belowBar", shape: e.kind === "V" ? "arrowDown" : "circle",
    size: 0.6, color: { F: css("--sma50"), D: css("--up"), S: css("--sma200"), V: css("--down") }[e.kind] })));
  $("chart-state").hidden = data.bars.length > 0;
  $("chart-state").textContent = "No bars for this interval.";
  $("asof").textContent = data.as_of ? (daily ? `End of day, ${data.as_of.slice(0, 10)}` : `Last bar ${data.as_of.slice(0, 16)} UTC, axis in ${data.timezone === "UTC" ? "UTC" : "New York time"}`) : "";
  $("late").hidden = !data.late;
  legend(null);
  applyRange();
}

function applyRange() {
  const bars = st.data?.bars;
  if (!bars?.length) return;
  const months = RANGES[st.range];
  if (months === null || typeof bars[0].time === "number") { chart.timeScale().fitContent(); return; }
  const last = new Date(bars.at(-1).time);
  const from = months === "ytd" ? `${last.getUTCFullYear()}-01-01` : new Date(Date.UTC(last.getUTCFullYear(), last.getUTCMonth() - months, last.getUTCDate())).toISOString().slice(0, 10);
  const first = bars.findIndex((b) => b.time >= from);
  chart.timeScale().setVisibleLogicalRange({ from: first - 0.5, to: bars.length + 1.5 });
}

function toolbar() {
  const can = symbol()?.intervals || [];
  if (!can.includes(st.interval)) st.interval = can.includes("1D") ? "1D" : can.includes("15m") ? "15m" : can[0] || "1D";
  $("intervals").replaceChildren(...INTERVALS.map((i) => h("button", { type: "button", "aria-pressed": String(i === st.interval), disabled: !can.includes(i), title: can.includes(i) ? null : "No bars stored for this interval", onclick: () => { st.interval = i; persist(); toolbar(); draw(); } }, i)));
  $("ranges").replaceChildren(...Object.keys(RANGES).map((r) => h("button", { type: "button", "aria-pressed": String(r === st.range), disabled: !["1D", "1W", "1M"].includes(st.interval), onclick: () => { st.range = r; persist(); toolbar(); applyRange(); } }, r)));
}

// ---- watchlist and search ----
function watchlist() {
  $("watchlist").replaceChildren(...st.symbols.map((s) => h("tr", { "data-ticker": s.ticker, "aria-current": s.ticker === st.ticker ? "true" : null, onclick: () => open(s.ticker) },
    h("td", {}, h("button", { class: "link", type: "button", title: `${s.name}, ${s.as_of || "no data"}` }, s.ticker)), h("td", { class: "r" }, fmt.price(s.last)),
    h("td", { class: `r ${tone(s.change)}` }, s.change === null ? "–" : fmt.chg(s.change, 2)))));
}
document.addEventListener("keydown", (e) => {
  const typing = /INPUT|SELECT|TEXTAREA/.test(document.activeElement.tagName);
  if (e.key === "/" && !typing) { e.preventDefault(); $("search").focus(); }
  if (["ArrowDown", "ArrowUp"].includes(e.key) && !typing && !document.querySelector("dialog[open]") && document.activeElement.getAttribute("role") !== "tab") {
    const i = st.symbols.findIndex((s) => s.ticker === st.ticker) + (e.key === "ArrowDown" ? 1 : -1);
    if (st.symbols[i]) { e.preventDefault(); open(st.symbols[i].ticker); }
  }
});
let hit = 0;
function search() {
  const q = $("search").value.trim().toLowerCase();
  const found = q ? st.symbols.filter((s) => s.ticker.toLowerCase().startsWith(q) || s.name.toLowerCase().includes(q)).slice(0, 8) : [];
  hit = Math.min(hit, Math.max(found.length - 1, 0));
  $("hits").hidden = !q; $("search").setAttribute("aria-expanded", String(Boolean(q)));
  $("hits").replaceChildren(...(found.length ? found.map((s, i) => h("li", { role: "option", "aria-selected": String(i === hit), onmousedown: () => pick(s.ticker) }, h("strong", {}, s.ticker), ` ${s.name}`)) : [h("li", {}, "No match")]));
  return found;
}
function pick(ticker) { $("search").value = ""; hit = 0; search(); $("search").blur(); open(ticker); }
$("search").addEventListener("input", () => { hit = 0; search(); });
$("search").addEventListener("blur", () => { $("hits").hidden = true; });
$("search").addEventListener("keydown", (e) => {
  if (e.key === "ArrowDown") hit += 1; else if (e.key === "ArrowUp") hit = Math.max(0, hit - 1); else if (e.key === "Escape") { $("search").blur(); return; }
  const found = search();
  if (e.key === "Enter" && found[hit]) pick(found[hit].ticker);
});

// ---- company panel and tabs ----
const ROWS = [["Revenue", "revenue", fmt.money], ["Revenue YoY", "revenue_yoy", fmt.chg], ["Operating income", "operating_income", fmt.money], ["Net income", "net_income", fmt.money], ["Net income YoY", "net_income_yoy", fmt.chg], ["Diluted EPS", "eps_diluted", fmt.num], ["Net margin", "net_margin", fmt.pct], ["Operating margin", "operating_margin", fmt.pct], ["Total assets", "total_assets", fmt.money], ["Total liabilities", "total_liabilities", fmt.money], ["Stockholders' equity", "stockholders_equity", fmt.money], ["Liabilities / equity", "debt_to_equity", fmt.num]];

function bars(title, periods, key, format) {
  const NS = "http://www.w3.org/2000/svg";
  const s = (tag, attrs, text) => { const e = document.createElementNS(NS, tag); for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v); if (text) e.textContent = text; return e; };
  const data = [...periods].reverse();
  const vals = data.map((p) => p[key] ?? 0), hi = Math.max(0, ...vals), lo = Math.min(0, ...vals), span = hi - lo || 1;
  const y = (v) => 4 + ((hi - v) / span) * 74, w = 260 / data.length;
  const svg = s("svg", { viewBox: "0 0 260 96", role: "img", "aria-label": `${title}: ${data.map((p) => `${p.period} ${format(p[key])}`).join(", ")}` });
  data.forEach((p, i) => {
    if (p[key] !== null) { const r = s("rect", { x: i * w + 3, width: w - 6, y: Math.min(y(p[key]), y(0)), height: Math.max(1, Math.abs(y(p[key]) - y(0))), rx: 1.5, class: p[key] < 0 ? "neg" : "" }); r.append(s("title", {}, `${p.period}: ${format(p[key])}`)); svg.append(r); }
    svg.append(s("text", { x: i * w + w / 2, y: 93, "text-anchor": "middle" }, p.period.replace(/^FY20/, "").replace(" ", "")));
  });
  svg.append(s("line", { x1: 0, x2: 260, y1: y(0), y2: y(0) }));
  return h("figure", {}, h("figcaption", {}, title), svg);
}

async function financials(view = "quarterly") {
  const box = $("p-fin"), ticker = st.ticker;
  if (symbol()?.asset_class === "crypto") { box.replaceChildren(state("Crypto has no company financials.")); return; }
  box.replaceChildren(state("Loading…"));
  try {
    const d = await api(`/api/companies/${ticker}/financials?view=${view}`);
    if (ticker !== st.ticker) return;
    const seg = h("div", { class: "seg" }, [["quarterly", "Quarters"], ["annual", "Full years"]].map(([v, l]) => h("button", { type: "button", "aria-pressed": String(v === view), onclick: () => financials(v) }, l)));
    if (!d.periods.length) { box.replaceChildren(seg, state("No periods in the database.")); return; }
    box.replaceChildren(seg, h("div", { class: "bars" }, bars("Revenue", d.periods, "revenue", fmt.money), bars("Net income", d.periods, "net_income", fmt.money), bars("Net margin", d.periods, "net_margin", fmt.pct)),
      h("div", { class: "scroll" }, h("table", { class: "grid" },
        h("thead", {}, h("tr", {}, h("th", {}, "Figure"), d.periods.map((p) => h("th", { class: "r" }, h("a", { href: `/documents/${p.doc_id}` }, p.period), h("br"), h("span", {}, `ended ${p.period_end}`), h("br"), h("a", { href: p.filing_url, rel: "noopener", target: "_blank" }, "SEC filing"), p.has_restatement ? h("span", { class: "tag warn" }, "restated") : null)))),
        h("tbody", {}, ROWS.map(([label, key, f]) => h("tr", {}, h("th", {}, label), d.periods.map((p) => h("td", { class: `r ${p[key] === null ? "muted" : ""}` }, f(p[key])))))))),
      ...d.notes.map((n) => h("p", { class: "muted" }, n)), h("p", { class: "muted" }, "The fourth quarter is not reported separately, so it appears only inside the full year."));
    if (view === "quarterly") panel(d.periods[0]);
  } catch (e) { box.replaceChildren(state(e.message, true)); }
}

async function panel(latest) {
  const s = symbol(), ticker = st.ticker;
  const vol = await api(`/api/panes/${ticker}?name=volatility`).then((v) => v.series.vol_20d.at(-1)?.value ?? null).catch(() => null);
  const button = await analyseButton(ticker, onReport);
  if (ticker !== st.ticker) return;
  const c = st.companies?.find((x) => x.ticker === ticker);
  $("company-body").replaceChildren(h("strong", {}, s.name), h("dl", {}, [["Sector", c?.sector], ["Latest quarter", latest.period], ["Revenue", fmt.money(latest.revenue)], ["Net margin", fmt.pct(latest.net_margin)], ["20-day volatility", fmt.pct(vol)]].flatMap(([k, v]) => [h("dt", {}, k), h("dd", {}, v ?? "–")])), button);
}

function onReport(job) { select("t-report"); st.stopReport?.(); st.stopReport = watchReport(job.id, $("p-report"), onReport); }
async function lastReport() {
  st.stopReport?.();
  const ticker = st.ticker, box = $("p-report");
  try {
    const list = await api(`/api/analyses?ticker=${ticker}`);
    if (ticker !== st.ticker) return;
    if (list.length) st.stopReport = watchReport(list[0].id, box, onReport);
    else box.replaceChildren(state(symbol()?.asset_class === "crypto" ? "The agent analyses companies with SEC filings, not crypto." : "No report yet. Use “Analyse with agent” to write one."));
  } catch (e) { box.replaceChildren(state(e.message, true)); }
}
async function filings() {
  try {
    const all = (await api(`/api/events/${st.ticker}`)).filter((e) => e.kind === "F").reverse();
    $("p-filings").replaceChildren(grid([{ label: "Filed", cell: (r) => r.time }, { label: "Period", cell: (r) => h("a", { href: `/documents/${r.doc_id}` }, r.text.replace("Filed ", "")) }], all, { empty: "No filings for this symbol." }));
  } catch (e) { $("p-filings").replaceChildren(state(e.message, true)); }
}

const tabs = [...document.querySelectorAll("[role=tab]")];
function select(id) { for (const t of tabs) { const on = t.id === id; t.setAttribute("aria-selected", String(on)); t.tabIndex = on ? 0 : -1; $(t.getAttribute("aria-controls")).hidden = !on; } }
tabs.forEach((t, i) => {
  t.addEventListener("click", () => select(t.id));
  t.addEventListener("keydown", (e) => { const n = { ArrowRight: i + 1, ArrowLeft: i - 1 }[e.key]; if (tabs[n]) { select(tabs[n].id); tabs[n].focus(); } });
});
$("ask").addEventListener("submit", async (e) => {
  e.preventDefault();
  const input = e.target.elements.question, question = input.value.trim(), button = e.target.querySelector("button");
  const box = h("div", { class: "answer" }, h("strong", {}, question), state("Reading the data…"));
  $("answers").prepend(box); button.disabled = true; input.value = "";
  try {
    const a = await api("/api/ask", { question, ticker: st.ticker });
    const body = h("div"); body.innerHTML = a.answer_html; // server-sanitised
    box.replaceChildren(h("strong", {}, question), body, a.warnings.length ? h("p", { class: "error" }, `Unknown sources: ${a.warnings[0].detail.join(", ")}`) : "", h("p", { class: "muted" }, `${a.seconds} s. AI answer from filings and price data, not investment advice. `, votes(`/api/ask/${a.id}/feedback`)));
  } catch (x) { box.replaceChildren(h("strong", {}, question), state(x.message, true)); }
  button.disabled = false;
});

// ---- wiring ----
function open(ticker, push = true) {
  st.ticker = ticker;
  if (push) history.pushState({}, "", `/chart/${ticker}`);
  document.cookie = `ticker=${ticker}; path=/; max-age=31536000; samesite=lax; secure`;
  document.title = `${ticker} · Voltaire`;
  $("symbol").textContent = ticker; $("name").textContent = symbol()?.name || "";
  $("watch").classList.remove("open"); $("answers").replaceChildren();
  $("company-body").replaceChildren(h("strong", {}, symbol()?.name || ""), symbol()?.asset_class === "crypto" ? state("Crypto pair. Bars exist only for stream sessions, so gaps are real.") : "");
  toolbar(); watchlist(); draw(); financials(); lastReport(); filings();
}
addEventListener("popstate", () => open(location.pathname.split("/").pop(), false));
addEventListener("themechange", draw);
$("drawer").addEventListener("click", () => $("watch").classList.toggle("open"));
for (const el of [$("style"), $("adjusted"), $("markers"), $("pane"), ...document.querySelectorAll("[data-sma]")]) el.addEventListener("change", draw);
try {
  [st.symbols, st.companies] = await Promise.all([api("/api/symbols"), api("/api/companies")]);
  open(st.ticker, false);
  if (location.hash === "#report") select("t-report");
} catch (e) { $("chart-state").textContent = e.message; }
