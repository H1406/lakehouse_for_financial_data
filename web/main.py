"""Voltaire web app: login, charts, companies, agent reports, operations.

Every request needs a session unless its path is in PUBLIC (deny by default, in one middleware). The browser talks
only to this app; this app talks to Postgres and to the agents service.
"""

import asyncio
import json
import logging
import re
import time
import uuid
from contextlib import asynccontextmanager
from datetime import date
from pathlib import Path
from typing import Annotated, Literal

import requests
from fastapi import FastAPI, Form, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, PlainTextResponse, RedirectResponse, Response
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel, Field
from starlette.concurrency import run_in_threadpool
from starlette.exceptions import HTTPException as StarletteHTTPException

from web import analyses, auth, db, market

logging.basicConfig(level=logging.INFO, format='{"ts":"%(asctime)s","level":"%(levelname)s","logger":"%(name)s",'
                                               '"msg":"%(message)s"}')
log = logging.getLogger("web")
HERE = Path(__file__).parent
PUBLIC = {"/login", "/healthz", "/readyz"}
HEADERS = {
    "Content-Security-Policy": "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; "
                               "connect-src 'self'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'",
    "X-Content-Type-Options": "nosniff", "Referrer-Policy": "same-origin", "X-Frame-Options": "DENY",
    "Strict-Transport-Security": "max-age=31536000",
}


@asynccontextmanager
async def lifespan(_: FastAPI):
    auth.bootstrap()
    db.run("delete from app.request_log where at < now() - interval '30 days'")
    analyses.start()
    yield


app = FastAPI(title="Voltaire", lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
app.mount("/static", StaticFiles(directory=HERE / "static"), name="static")
templates = Jinja2Templates(directory=HERE / "templates")


# ---- the gate -------------------------------------------------------------------------------------------

def _denied(request: Request) -> Response:
    if request.url.path.startswith("/api/"):
        return _error(request, 401, "Log in first.")
    return RedirectResponse("/login", 303)


def _error(request: Request, status: int, message: str) -> JSONResponse:
    return JSONResponse({"error": message, "request_id": request.state.request_id}, status)


async def _gate(request: Request) -> Response | None:
    """None = let the request through; otherwise the refusal to send."""
    path = request.url.path
    if path in PUBLIC or path.startswith("/static/"):
        return None
    token = request.cookies.get(auth.COOKIE)
    user = await run_in_threadpool(auth.session, token)
    if not user:
        return _denied(request)
    if user["must_change_password"] and path not in ("/account/password", "/logout"):
        return _error(request, 403, "Change your password first.") if path.startswith("/api/") else (
            RedirectResponse("/account/password", 303))
    # Pages send the CSRF token as a form field (checked in their routes), scripts as a header (checked here).
    if request.method not in ("GET", "HEAD") and path not in ("/account/password", "/logout") and not auth.csrf_ok(
            token, request.headers.get("x-csrf-token")):
        return _error(request, 403, "The page is out of date. Reload it.")
    request.state.user = user
    return None


@app.middleware("http")
async def gate(request: Request, call_next) -> Response:
    request.state.request_id = uuid.uuid4().hex  # also the agent's run_id: one id across web, agents and run_log
    started = time.monotonic()
    try:
        response = await _gate(request) or await call_next(request)
    except Exception:  # noqa: BLE001 - the details go to the log, the user gets the id to quote
        log.exception("request failed id=%s", request.state.request_id)
        response = _error(request, 500, "Something went wrong.")
    response.headers.update(HEADERS)
    response.headers["X-Request-ID"] = request.state.request_id
    if not request.url.path.startswith("/static/"):
        response.headers["Cache-Control"] = "no-store"
        ms = round((time.monotonic() - started) * 1000, 1)
        route = getattr(request.scope.get("route"), "path", "(none)")
        log.info("%s %s status=%s ms=%s id=%s", request.method, route, response.status_code, ms,
                 request.state.request_id)
        if route not in PUBLIC | {"(none)", "/auth/check"}:
            task = asyncio.create_task(run_in_threadpool(_log_request, request.state.request_id, request.method, route,
                                                         response.status_code, ms))
            _tasks.add(task)
            task.add_done_callback(_tasks.discard)
    return response


_tasks: set = set()  # keeps a reference: asyncio may otherwise drop a pending task


def _log_request(*values) -> None:
    try:
        db.run("insert into app.request_log (request_id, method, route, status, ms) values (%s, %s, %s, %s, %s)",
               values)
    except Exception as exc:  # noqa: BLE001 - fail-open: telemetry never breaks a page
        log.warning("request_log write failed: %s", type(exc).__name__)


@app.exception_handler(analyses.Refused)
async def refused(request: Request, exc: analyses.Refused) -> Response:
    return _error(request, exc.status, str(exc))


@app.exception_handler(RequestValidationError)
async def invalid(request: Request, exc: RequestValidationError) -> Response:
    fields = ", ".join(sorted({str(e["loc"][-1]) for e in exc.errors()}))
    return _error(request, 400, f"Invalid value: {fields}")


@app.exception_handler(StarletteHTTPException)
async def http_error(request: Request, exc: StarletteHTTPException) -> Response:
    return _error(request, exc.status_code, str(exc.detail))


def page(request: Request, name: str, status: int = 200, **context) -> Response:
    cookie = request.cookies.get(auth.COOKIE, "")
    return templates.TemplateResponse(request, name, {
        "user": getattr(request.state, "user", None), "csrf": auth.csrf_for(cookie), **context}, status)


# ---- login ----------------------------------------------------------------------------------------------

LOGIN_SEED = "login_seed"  # there is no session yet, so the login form's CSRF token hangs on this short-lived cookie


def _login_page(request: Request, status: int = 200, error: str | None = None) -> Response:
    seed = request.cookies.get(LOGIN_SEED) or uuid.uuid4().hex
    response = templates.TemplateResponse(request, "login.html", {
        "csrf": auth.csrf_for(seed), "error": error, "user": None}, status)
    response.set_cookie(LOGIN_SEED, seed, max_age=3600, httponly=True, secure=True, samesite="lax")
    return response


@app.get("/login")
def login_form(request: Request) -> Response:
    return _login_page(request)


@app.post("/login")
def login(request: Request, username: Annotated[str, Form()] = "", password: Annotated[str, Form()] = "",
          csrf: Annotated[str, Form()] = "") -> Response:
    if not auth.csrf_ok(request.cookies.get(LOGIN_SEED), csrf):
        return _login_page(request, 403, "The form expired. Try again.")
    try:
        token = auth.login(username, password, request.client.host if request.client else "?")
    except auth.LoginError as exc:
        return _login_page(request, 429 if isinstance(exc, auth.LockedOut) else 401, str(exc))
    response = RedirectResponse("/", 303)
    response.set_cookie(auth.COOKIE, token, max_age=7 * 86400, httponly=True, secure=True, samesite="lax")
    response.delete_cookie(LOGIN_SEED)
    return response


def _form_csrf(request: Request, csrf: str) -> str:
    token = request.cookies.get(auth.COOKIE)
    if not auth.csrf_ok(token, csrf):
        raise HTTPException(403, "The page is out of date. Reload it.")
    return token


@app.post("/logout")
def logout(request: Request, csrf: Annotated[str, Form()] = "") -> Response:
    auth.logout(_form_csrf(request, csrf))
    response = RedirectResponse("/login", 303)
    response.delete_cookie(auth.COOKIE)
    return response


@app.get("/account/password")
def password_form(request: Request) -> Response:
    return page(request, "password.html", error=None)


@app.post("/account/password")
def password_change(request: Request, current: Annotated[str, Form()] = "", new: Annotated[str, Form()] = "",
                    repeat: Annotated[str, Form()] = "", csrf: Annotated[str, Form()] = "") -> Response:
    _form_csrf(request, csrf)
    error = "The new passwords do not match." if new != repeat else auth.change_password(
        request.state.user["id"], current, new)
    if error:
        return page(request, "password.html", 400, error=error)
    return RedirectResponse("/login", 303)  # every session has ended, including this one


@app.get("/auth/check")
def auth_check() -> Response:
    """Caddy asks this before it forwards a request to Airflow, Grafana or the data browser."""
    return Response(status_code=204)


# ---- pages ----------------------------------------------------------------------------------------------

def known(ticker: str) -> dict:
    found = market.company(ticker) if re.fullmatch(r"[A-Z]{1,10}", ticker) else None
    if not found:
        raise HTTPException(404, "Unknown ticker.")
    return found


@app.get("/")
def home(request: Request) -> Response:
    last = request.cookies.get("ticker", "")
    return RedirectResponse(f"/chart/{last if re.fullmatch(r'[A-Z]{1,10}', last) else 'NVDA'}", 303)


@app.get("/chart/{ticker}")
def chart_page(request: Request, ticker: str) -> Response:
    if not re.fullmatch(r"[A-Z]{1,10}", ticker) or not market.company(ticker):
        return RedirectResponse("/chart/NVDA", 303)
    return page(request, "chart.html", ticker=ticker, active="chart")


@app.get("/companies")
def companies_page(request: Request) -> Response:
    return page(request, "companies.html", active="companies")


@app.get("/reports")
def reports_page(request: Request) -> Response:
    return page(request, "reports.html", active="reports")


@app.get("/reports/{analysis_id}")
def report_page(request: Request, analysis_id: int) -> Response:
    return page(request, "report.html", active="reports", analysis_id=analysis_id)


@app.get("/documents/{doc_id}")
def document_page(request: Request, doc_id: str) -> Response:
    doc = market.document(doc_id)
    if not doc:
        raise HTTPException(404, "Unknown document.")
    return page(request, "document.html", doc=doc, html=analyses.render(doc["markdown"]))


@app.get("/ops")
def ops_page(request: Request) -> Response:
    return page(request, "ops.html", active="ops")


# ---- API: market data -------------------------------------------------------------------------------------

@app.get("/api/symbols")
def api_symbols() -> list[dict]:
    return market.symbols()


@app.get("/api/bars/{ticker}")
def api_bars(request: Request, ticker: str, interval: Literal["1m", "5m", "15m", "1h", "1D", "1W", "1M"] = "1D",
             to: date | None = None, adjusted: bool = False) -> dict:
    known(ticker)
    start = request.query_params.get("from")  # `from` is a Python keyword
    try:
        start = date.fromisoformat(start) if start else None
    except ValueError:
        raise HTTPException(400, "Invalid value: from") from None
    return market.bars(ticker, interval, start, to, adjusted)


@app.get("/api/panes/{ticker}")
def api_panes(ticker: str, name: Literal["volatility", "drawdown"]) -> dict:
    known(ticker)
    return market.pane(ticker, name)


@app.get("/api/events/{ticker}")
def api_events(ticker: str) -> list[dict]:
    known(ticker)
    return market.events(ticker)


@app.get("/api/companies")
def api_companies() -> list[dict]:
    return market.companies()


@app.get("/api/companies/{ticker}/financials")
def api_financials(ticker: str, view: Literal["quarterly", "annual"] = "quarterly") -> dict:
    known(ticker)
    return market.financials(ticker, view)


@app.get("/api/documents/{doc_id}")
def api_document(doc_id: str) -> dict:
    doc = market.document(doc_id)
    if not doc:
        raise HTTPException(404, "Unknown document.")
    return doc


# ---- API: agent ------------------------------------------------------------------------------------------

class AnalysisRequest(BaseModel):
    ticker: str
    focus: Literal["overview", "growth", "profitability", "balance_sheet", "market_risk", "question"] = "overview"
    question: str | None = Field(None, max_length=500)
    force: bool = False


class AskRequest(BaseModel):
    question: str = Field(min_length=3, max_length=500)
    ticker: str | None = None


class Feedback(BaseModel):
    value: Literal[-1, 1]


@app.post("/api/analyses")
def api_analyse(request: Request, body: AnalysisRequest) -> Response:
    known(body.ticker)
    question = (body.question or "").strip() or None
    if (body.focus == "question") != (question is not None):
        raise HTTPException(400, "Invalid value: question")
    status, out = analyses.create(body.ticker, body.focus, question, body.force, request.state.request_id)
    return JSONResponse(out, status)


@app.get("/api/analyses")
def api_analyses(ticker: str | None = None) -> list[dict]:
    return analyses.history(ticker)


def _analysis(analysis_id: int) -> dict:
    found = analyses.get(analysis_id)
    if not found:
        raise HTTPException(404, "Unknown report.")
    return found


@app.get("/api/analyses/{analysis_id}")
def api_analysis(analysis_id: int) -> dict:
    return _analysis(analysis_id)


@app.get("/api/analyses/{analysis_id}/download")
def api_download(analysis_id: int) -> Response:
    a = _analysis(analysis_id)
    if not a["report_md"]:
        raise HTTPException(404, "This run has no report.")
    name = f"{a['ticker']}-{a['focus']}-{a['created_at'][:10]}.md"
    return PlainTextResponse(a["report_md"], headers={"Content-Disposition": f'attachment; filename="{name}"'},
                             media_type="text/markdown")


@app.post("/api/analyses/{analysis_id}/feedback")
def api_analysis_feedback(analysis_id: int, body: Feedback) -> dict:
    return {"ok": analyses.feedback("analyses", analysis_id, body.value)}


@app.post("/api/ask")
def api_ask(request: Request, body: AskRequest) -> dict:
    if body.ticker:
        known(body.ticker)
    return analyses.ask(body.question, body.ticker, request.state.request_id)


@app.post("/api/ask/{ask_id}/feedback")
def api_ask_feedback(ask_id: int, body: Feedback) -> dict:
    return {"ok": analyses.feedback("ask_log", ask_id, body.value)}


@app.get("/api/agent")
def api_agent() -> dict:
    return {"blocked": analyses.agent_block(), "usage": analyses.usage_today()}


# ---- API: operations --------------------------------------------------------------------------------------

INCIDENT = ("incident_id as id, detected_at::text, alert_name, severity, dag_id, task_id, agent_diagnosis, "
            "human_verdict, resolved_at::text")


@app.get("/api/incidents")
def api_incidents() -> list[dict]:
    return db.rows(f"select {INCIDENT} from ops.incident order by incident_id desc limit 100")


@app.get("/api/incidents/{incident_id}")
def api_incident(incident_id: int) -> dict:
    found = db.one(f"select {INCIDENT}, details from ops.incident where incident_id = %s", (incident_id,))
    if not found:
        raise HTTPException(404, "Unknown incident.")
    note = db.one("select f.payload ->> 'answer' as note from agent.run_log f join agent.run_log s "
                  "on s.run_id = f.run_id and s.event = 'start' where f.agent = 'triage' and f.event = 'final' "
                  "and s.payload ->> 'user' like %s order by f.id desc limit 1", (f"Triage incident {incident_id}:%",))
    found["note_html"] = analyses.render(note["note"]) if note and note["note"] else None
    return found


@app.post("/api/incidents/{incident_id}/triage")
def api_triage(incident_id: int) -> dict:
    api_incident(incident_id)
    if reason := analyses.agent_block():
        raise analyses.Refused(503, reason)
    try:
        requests.post(f"{analyses.AGENTS_URL}/triage", json={"incident_id": incident_id},
                      timeout=400).raise_for_status()
    except requests.RequestException:
        raise analyses.Refused(503, "The triage agent failed.") from None
    return api_incident(incident_id)


@app.get("/api/health/pipeline")
def api_pipeline() -> dict:
    return {
        "loads": db.rows("select coalesce(source, dag_id) as source, entity, max(finished_at)::text as last_success, "
                         "round((extract(epoch from now() - max(finished_at)) / 3600)::numeric, 1)::float as hours_ago "
                         "from ops.pipeline_run where status = 'success' group by 1, 2 order by 4"),
        "reconciliation": db.rows("select checked_at::text, source, entity, layer_from || ' → ' || layer_to as hop, "
                                  "count_from, count_to, missing, duplicates, status from ops.reconciliation "
                                  "order by checked_at desc limit 20"),
        "dbt": db.one("select max(generated_at)::text as at, count(*) as nodes, count(*) filter (where status in "
                      "('error', 'fail', 'runtime error')) as failed from ops.dbt_result where invocation_id = "
                      "(select invocation_id from ops.dbt_result order by generated_at desc limit 1)"),
        "llm": analyses.usage_today(), "agent_blocked": analyses.agent_block(),
    }


# ---- checks ---------------------------------------------------------------------------------------------

@app.get("/healthz")
def healthz() -> dict:
    return {"ok": True}


@app.get("/readyz")
def readyz() -> Response:
    try:
        db.one("select 1")
    except Exception:  # noqa: BLE001
        return JSONResponse({"database": "down"}, 503)
    return Response(json.dumps({"database": "ok"}), media_type="application/json")
