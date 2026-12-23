"""Web tests run against `web_test`: a schema-only copy of the warehouse made by scripts/web_test_db.sh, so they use
the real tables, roles and grants. The agents service is replaced by a stub; nothing leaves the machine."""

import os

os.environ.setdefault("PG_HOST", "localhost")
os.environ.setdefault("PG_PORT", "5432" if os.getenv("CI") else "15432")
os.environ["PG_DB"] = "web_test"
os.environ["WEB_ADMIN_PASSWORD"] = "first-time-secret-1"
os.environ["WEB_ADMIN_USER"] = "admin"

import re  # noqa: E402
from datetime import date, timedelta  # noqa: E402

import psycopg  # noqa: E402
import pytest  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from web import analyses, main  # noqa: E402

PASSWORD = "my-own-long-secret-2"


@pytest.fixture(scope="session")
def admin():
    pw = os.getenv("POSTGRES_PASSWORD", "postgres")
    with psycopg.connect(host=os.environ["PG_HOST"], port=os.environ["PG_PORT"], dbname="web_test", user="postgres",
                         password=pw, autocommit=True) as conn:
        yield conn


@pytest.fixture
def clean(admin):
    admin.execute("truncate app.users, app.sessions, app.login_attempts, app.analyses, app.ask_log, app.request_log, "
                  "agent.run_log, marts.dim_company, marts.fct_prices_daily, marts.mart_fact_sheet_inputs cascade")
    admin.execute("insert into marts.dim_company (ticker, name, sector, asset_class) values "
                  "('TEST', 'Test Corp.', 'Energy', 'equity'), ('COIN', 'Coin', 'Crypto', 'crypto')")
    day, n = date(2024, 1, 1), 0  # a Monday
    while n < 300:
        if day.weekday() < 5:
            n += 1
            admin.execute("insert into marts.fct_prices_daily (ticker, trade_date, open, high, low, close, adj_open, "
                          "adj_high, adj_low, adj_close, volume, div_cash, split_factor) values "
                          "('TEST', %s, %s, %s, %s, %s, 1, 1, 1, 1, 10, 0, 1)", (day, n, n + 2, n - 0.5, n + 1))
        day += timedelta(days=1)
    admin.execute("insert into marts.mart_fact_sheet_inputs (ticker, cik, name, sector, fiscal_year, fiscal_period, "
                  "period_end, filed_date, accession_no, revenue, has_restatement) values "
                  "('TEST', '1', 'Test Corp.', 'Energy', 2024, 'Q1', '2024-03-31', '2024-05-01', '0-1-2', 5e9, false)")


class Agents:
    """Stands in for the agents service."""

    def __init__(self):
        self.calls, self.health, self.fail = [], {"ok": True, "llm": True}, False
        self.report = {"status": "done", "report_md": "# R\n\nRevenue $5.00 billion [TEST-2024-Q1].", "warnings": [],
                       "usage": {"prompt_tokens": 1000, "completion_tokens": 100}, "seconds": 1.0}

    def _reply(self, body):
        outer = self

        class R:
            def raise_for_status(self):
                if outer.fail:
                    raise main.requests.HTTPError("500")

            def json(self):
                return body
        return R()

    def get(self, url, **_):
        if self.health is None:
            raise main.requests.ConnectionError
        return self._reply(self.health)

    def post(self, url, json=None, **_):
        self.calls.append((url.rsplit("/", 1)[-1], json))
        return self._reply(self.report)


@pytest.fixture
def agents(monkeypatch):
    stub = Agents()
    monkeypatch.setattr(analyses.requests, "get", stub.get)
    monkeypatch.setattr(analyses.requests, "post", stub.post)
    monkeypatch.setattr(analyses, "start", lambda: None)  # tests drive the queue with _work_one()
    return stub


@pytest.fixture
def anon(clean, agents):
    with TestClient(main.app, base_url="https://testserver", follow_redirects=False) as c:
        yield c


def csrf_in(html: str) -> str:
    return re.search(r'name="csrf" value="([0-9a-f]+)"', html)[1]


def do_login(c, password, user="admin"):
    token = csrf_in(c.get("/login").text)
    return c.post("/login", data={"username": user, "password": password, "csrf": token})


@pytest.fixture
def client(anon):
    """Logged in, with the forced password change behind us."""
    assert do_login(anon, "first-time-secret-1").status_code == 303
    token = csrf_in(anon.get("/account/password").text)
    r = anon.post("/account/password", data={"current": "first-time-secret-1", "new": PASSWORD, "repeat": PASSWORD,
                                             "csrf": token})
    assert r.headers["location"] == "/login"
    assert do_login(anon, PASSWORD).status_code == 303
    anon.headers["X-CSRF-Token"] = main.auth.csrf_for(anon.cookies["session"])
    return anon
