"""Agent reports and questions: a one-at-a-time queue in Postgres, daily limits, progress from agent.run_log.

The queue is the app.analyses table, so a restart loses nothing but the running job (marked failed on start).
shortcut: one worker thread in one web process, enough for one admin; more processes need `for update skip locked`.
"""

import json
import logging
import os
import threading
import time
from html import escape

import requests
from markdown_it import MarkdownIt

from agents.retrieval.documents import CITATION
from web import db

log = logging.getLogger("web.analyses")
AGENTS_URL = os.getenv("AGENTS_URL", "http://agents:8090")
FOCUSES = ("overview", "growth", "profitability", "balance_sheet", "market_risk", "question")
MAX_WAITING = 3
MAX_REPORTS, MAX_QUESTIONS = int(os.getenv("MAX_REPORTS_DAY", "20")), int(os.getenv("MAX_QUESTIONS_DAY", "100"))
MAX_USD = float(os.getenv("MAX_LLM_USD_DAY", "1"))
# deepseek-flash, peak price without cache hits (checked 2026-12-22): an upper bound, so the cap errs early.
USD_IN, USD_OUT = float(os.getenv("LLM_USD_PER_M_IN", "0.30")), float(os.getenv("LLM_USD_PER_M_OUT", "1.20"))
_wake = threading.Event()


class Refused(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status


def cost(tokens_in: int, tokens_out: int) -> float:
    return (tokens_in * USD_IN + tokens_out * USD_OUT) / 1e6


def usage_today() -> dict:
    """Spend counts every agent run of the UTC day, triage included, from the runs' own log."""
    r = db.one("""
        select (select count(*) from app.analyses where created_at >= date_trunc('day', now(), 'UTC')) as reports,
               (select count(*) from app.ask_log where created_at >= date_trunc('day', now(), 'UTC')) as questions,
               coalesce(sum((payload -> 'usage' ->> 'prompt_tokens')::bigint), 0)::bigint as tokens_in,
               coalesce(sum((payload -> 'usage' ->> 'completion_tokens')::bigint), 0)::bigint as tokens_out
        from agent.run_log where event = 'final' and created_at >= date_trunc('day', now(), 'UTC')
          and payload @? '$.usage.prompt_tokens ? (@.type() == "number")'  -- older rows hold '***' here""")
    return {**r, "usd": round(cost(r["tokens_in"], r["tokens_out"]), 4), "max_reports": MAX_REPORTS,
            "max_questions": MAX_QUESTIONS, "max_usd": MAX_USD}


def agent_block() -> str | None:
    """Why the agent cannot run now, in words for the button; None when it can."""
    try:
        health = requests.get(f"{AGENTS_URL}/health", timeout=2).json()
    except (requests.RequestException, ValueError):
        session = db.one("select 1 from ops.watermark where source = 'stream' and entity = 'session_until' "
                         "and watermark_value::timestamptz > now()")
        return "Agents are paused for a streaming session." if session else "The agent service is not reachable."
    if not health.get("llm"):
        return "The agent has no LLM key configured."
    if usage_today()["usd"] >= MAX_USD:
        return f"The daily LLM budget of ${MAX_USD:g} is used up. It resets at 00:00 UTC."
    return None


def check_allowed(kind: str) -> None:
    if reason := agent_block():
        raise Refused(429 if "budget" in reason else 503, reason)
    used = usage_today()
    if kind == "report" and used["reports"] >= MAX_REPORTS:
        raise Refused(429, f"The limit of {MAX_REPORTS} reports a day is reached. It resets at 00:00 UTC.")
    if kind == "question" and used["questions"] >= MAX_QUESTIONS:
        raise Refused(429, f"The limit of {MAX_QUESTIONS} questions a day is reached. It resets at 00:00 UTC.")


def data_key(ticker: str) -> str | None:
    r = db.one("""select (select accession_no from marts.mart_fact_sheet_inputs where ticker = %(t)s
                          order by filed_date desc, period_end desc limit 1) as filing,
                         (select max(trade_date) from marts.fct_prices_daily where ticker = %(t)s) as priced""",
               {"t": ticker})
    return f"{r['filing']}|{r['priced']}" if r["filing"] else None


def create(ticker: str, focus: str, question: str | None, force: bool, run_id: str) -> tuple[int, dict]:
    key = data_key(ticker)
    if key is None:
        raise Refused(400, "This symbol has no financial data to analyse.")
    if not force:
        saved = db.one("select id, status, created_at::text from app.analyses where ticker = %s and focus = %s "
                       "and question is not distinct from %s and data_key = %s and status = 'done' "
                       "order by created_at desc limit 1", (ticker, focus, question, key))
        if saved:
            return 200, {**saved, "saved": True}
    check_allowed("report")
    with db.pool().connection() as conn, conn.transaction():
        conn.execute("select pg_advisory_xact_lock(hashtext('analyses'))")
        n = conn.execute("select count(*) as n from app.analyses where status = 'queued'").fetchone()["n"]
        if n >= MAX_WAITING:
            raise Refused(409, f"{n} reports are already waiting. Try again when one has finished.")
        new = conn.execute("insert into app.analyses (ticker, focus, question, status, run_id, data_key) "
                           "values (%s, %s, %s, 'queued', %s, %s) returning id, status",
                           (ticker, focus, question, run_id, key)).fetchone()
    _wake.set()
    return 202, new


def _work_one() -> bool:
    job = db.one("update app.analyses set status = 'running' where id = (select id from app.analyses "
                 "where status = 'queued' order by id limit 1) returning id, ticker, focus, question, run_id")
    if not job:
        return False
    out, error = {}, None
    try:
        resp = requests.post(f"{AGENTS_URL}/analyze", timeout=400, json={
            k: job[k] for k in ("ticker", "focus", "question", "run_id")})
        resp.raise_for_status()
        out = resp.json()
    except (requests.RequestException, ValueError) as exc:
        log.warning("analysis %s failed: %s", job["id"], type(exc).__name__)
        error = "The agent service failed or stopped during the run."
    if out.get("status") == "failed":
        error = "The language model could not be reached."
    use = out.get("usage", {})
    tokens = use.get("prompt_tokens", 0), use.get("completion_tokens", 0)
    db.run("update app.analyses set status = %s, report_md = %s, warnings = %s::jsonb, tokens_in = %s, "
           "tokens_out = %s, cost_usd = %s, seconds = %s, finished_at = now() where id = %s",
           ("failed" if error else out["status"], None if error else out["report_md"],
            json.dumps([{"kind": "error", "detail": error}] if error else out["warnings"]),
            *tokens, cost(*tokens), out.get("seconds"), job["id"]))
    log.info("analysis %s run_id=%s status=%s", job["id"], job["run_id"], "failed" if error else out["status"])
    return True


def _worker() -> None:
    while True:
        try:
            busy = _work_one()
        except Exception:  # noqa: BLE001 - a database hiccup must not kill the only worker
            log.exception("analysis worker")
            busy = False
            time.sleep(5)
        if not busy:
            _wake.wait(timeout=15)
            _wake.clear()


def start() -> None:
    db.run("update app.analyses set status = 'failed', finished_at = now(), "
           "warnings = '[{\"kind\": \"error\", \"detail\": \"The app restarted during this run.\"}]' "
           "where status = 'running'")
    threading.Thread(target=_worker, daemon=True, name="analyses").start()


# ---- progress and rendering -----------------------------------------------------------------------------

def steps(run_id: str) -> list[str]:
    """What the run has really done so far, in words, from its audit log."""
    out = []
    for e in db.rows("select event, tool_name, payload from agent.run_log where run_id = %s order by id", (run_id,)):
        args = (e["payload"] or {}).get("arguments")
        args = args if isinstance(args, dict) else {}
        match e["event"], e["tool_name"]:
            case "data_pack", _:
                p = e["payload"]
                out.append(f"Collected {p['quarters']} quarters, {p['years']} full years and market data")
            case "tool", "search_fact_sheets":
                period = "-".join(str(args[k]) for k in ("ticker", "fiscal_year", "fiscal_period") if args.get(k))
                out.append(f"Reading {period}" if period else "Searching the fact sheets")
            case "tool", "run_sql":
                sql = str(args.get("sql", "")).lower()
                topic = next((t for k, t in (("volatility", "volatility"), ("drawdown", "drawdown"),
                                             ("correlation", "correlation"), ("prices", "prices"),
                                             ("fundamentals", "financials"), ("fact_sheet", "financials"))
                              if k in sql), "the database")
                out.append(f"Checking {topic}")
            case "tool", "list_tables":
                out.append("Looking up the available tables")
            case "guardrail", _:
                out.append("Reached a run limit; writing with what it has")
            case "final", _:
                out.append("Checking sources and numbers")
    return out


def _safe_link(url: str) -> bool:
    return url.startswith(("https://www.sec.gov/", "/documents/"))


def _markdown() -> MarkdownIt:
    md = MarkdownIt("commonmark", {"html": False}).enable("table").disable(["image", "html_inline", "html_block"])
    md.validateLink = _safe_link  # anything else stays plain text
    return md


MD = _markdown()


def render(markdown: str, warnings: list[dict] = ()) -> str:
    """Agent text -> safe HTML: no raw HTML, links only to our fact sheets and sec.gov, doubtful numbers marked."""
    bad = {w["kind"]: w["detail"] for w in warnings}
    ungrounded = set(bad.get("ungrounded_citations", []))
    html = MD.render(CITATION.sub(
        lambda m: m[0] if m[1] in ungrounded else f"[{m[1]}](/documents/{m[1]})", markdown))
    for n in bad.get("unmatched_numbers", []):
        html = html.replace(escape(n), f'<mark title="Not found in the data">{escape(n)}</mark>')
    return html


def get(analysis_id: int) -> dict | None:
    a = db.one("select id, ticker, focus, question, status, run_id, report_md, warnings, tokens_in, tokens_out, "
               "cost_usd, seconds, feedback, created_at::text, finished_at::text from app.analyses where id = %s",
               (analysis_id,))
    if a:
        a["steps"] = steps(a["run_id"])
        a["report_html"] = render(a["report_md"], a["warnings"]) if a["report_md"] else None
    return a


def history(ticker: str | None) -> list[dict]:
    return db.rows("select id, ticker, focus, question, status, jsonb_array_length(warnings) as warnings, seconds, "
                   "cost_usd, feedback, created_at::text from app.analyses "
                   "where (%(t)s::text is null or ticker = %(t)s) order by id desc limit 200", {"t": ticker})


def ask(question: str, ticker: str | None, run_id: str) -> dict:
    check_allowed("question")
    started = time.monotonic()
    out, status = {}, "failed"
    try:
        resp = requests.post(f"{AGENTS_URL}/ask", timeout=300,
                             json={"question": question, "ticker": ticker, "run_id": run_id})
        resp.raise_for_status()
        out = resp.json()
        status = {"final": "done", "llm_error": "failed"}.get(out["stopped_by"], "incomplete")
    except (requests.RequestException, ValueError) as exc:
        log.warning("ask failed run_id=%s: %s", run_id, type(exc).__name__)
    use = out.get("usage", {})
    tokens = use.get("prompt_tokens", 0), use.get("completion_tokens", 0)
    seconds = round(time.monotonic() - started, 1)
    new = db.one("insert into app.ask_log (ticker, question, answer, run_id, status, tokens_in, tokens_out, cost_usd, "
                 "seconds) values (%s, %s, %s, %s, %s, %s, %s, %s, %s) returning id",
                 (ticker, question, out.get("answer"), run_id, status, *tokens, cost(*tokens), seconds))
    if status == "failed":
        raise Refused(503, "The agent could not answer. The chart and financials still work.")
    warnings = [{"kind": "ungrounded_citations", "detail": out["ungrounded_citations"]}] if out[
        "ungrounded_citations"] else []
    return {"id": new["id"], "answer_html": render(out["answer"], warnings), "citations": out["citations"],
            "warnings": warnings, "status": status, "seconds": seconds}


def feedback(table: str, row_id: int, value: int) -> bool:
    assert table in ("analyses", "ask_log")
    return db.one(f"update app.{table} set feedback = %s where id = %s returning id", (value, row_id)) is not None
