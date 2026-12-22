from web import analyses


def start(client, **body):
    return client.post("/api/analyses", json={"ticker": "TEST", **body})


def test_report_flow_reuse_and_run_again(client, agents):
    r = start(client)
    assert r.status_code == 202
    assert analyses._work_one()
    got = client.get(f"/api/analyses/{r.json()['id']}").json()
    assert got["status"] == "done" and 'href="/documents/TEST-2024-Q1"' in got["report_html"]
    assert agents.calls[0][1]["run_id"] == r.headers["x-request-id"]  # one id across web and agents
    again = start(client)
    assert again.status_code == 200 and again.json()["id"] == r.json()["id"]
    assert start(client, force=True).status_code == 202
    assert "attachment" in client.get(f"/api/analyses/{got['id']}/download").headers["content-disposition"]


def test_new_prices_make_a_new_report(client, admin):
    start(client)
    analyses._work_one()
    admin.execute("insert into marts.fct_prices_daily (ticker, trade_date, close) values ('TEST', '2026-01-02', 1)")
    assert start(client).status_code == 202


def test_queue_full(client):
    assert [start(client, force=True).status_code for _ in range(4)] == [202, 202, 202, 409]


def test_restart_fails_the_running_job_only(client, admin, monkeypatch):
    ids = [start(client, force=True).json()["id"] for _ in range(2)]
    admin.execute("update app.analyses set status = 'running' where id = %s", (ids[0],))
    monkeypatch.undo()  # the real start()
    monkeypatch.setattr(analyses.threading, "Thread", lambda **k: type("T", (), {"start": lambda self: None})())
    analyses.start()
    states = [r[0] for r in admin.execute("select status from app.analyses order by id").fetchall()]
    assert states == ["failed", "queued"]


def test_no_llm_key_agents_down_and_streaming_session_say_why(client, agents, admin):
    agents.health = {"ok": True, "llm": False}
    assert start(client).status_code == 503 and "key" in start(client).json()["error"]
    agents.health = None
    assert "not reachable" in start(client).json()["error"]
    admin.execute("insert into ops.watermark values ('stream', 'session_until', (now() + interval '1 hour')::text)")
    try:
        assert "streaming session" in client.get("/api/agent").json()["blocked"]
        assert client.get("/api/bars/TEST").status_code == 200  # the chart keeps working
    finally:
        admin.execute("delete from ops.watermark where source = 'stream' and entity = 'session_until'")


def test_spend_cap_and_daily_limits(client, admin, monkeypatch):
    monkeypatch.setattr(analyses, "MAX_REPORTS", 1)
    assert start(client).status_code == 202
    assert start(client, force=True).status_code == 429
    admin.execute("""insert into agent.run_log (run_id, agent, event, payload) values
                     ('x', 'triage', 'final', '{"usage": {"prompt_tokens": 9000000, "completion_tokens": 0}}')""")
    r = client.post("/api/ask", json={"question": "how is its margin?", "ticker": "TEST"})
    assert r.status_code == 429 and "budget" in r.json()["error"]


def test_agent_failure_is_a_clean_failed_report(client, agents):
    agents.fail = True
    i = start(client).json()["id"]
    analyses._work_one()
    got = client.get(f"/api/analyses/{i}").json()
    assert got["status"] == "failed" and got["warnings"][0]["kind"] == "error" and got["report_html"] is None


def test_bad_requests(client):
    assert start(client, focus="question").status_code == 400
    assert start(client, focus="question", question="x" * 501).status_code == 400
    assert start(client, ticker="COIN").status_code == 400  # crypto has no filings
    assert start(client, ticker="COIN'; drop table app.users--").status_code == 404


def test_agent_text_cannot_run_scripts_or_link_out():
    html = analyses.render('<script>alert(1)</script> <img src=x onerror=alert(1)> [x](javascript:alert(1)) '
                           '[y](https://evil.example/) ![z](https://evil.example/a.png) [ok](https://www.sec.gov/a)')
    assert "<script" not in html and "<img" not in html and "evil.example/\"" not in html
    assert html.count("href=") == 1 and 'href="https://www.sec.gov/a"' in html


def test_doubtful_sources_and_numbers_are_visible():
    html = analyses.render("Up 12.5% [TEST-1999-Q1]", [{"kind": "ungrounded_citations", "detail": ["TEST-1999-Q1"]},
                                                       {"kind": "unmatched_numbers", "detail": ["12.5%"]}])
    assert "<mark" in html and "href" not in html


def test_progress_comes_from_the_run_log(client, admin):
    admin.execute("""insert into agent.run_log (run_id, agent, event, tool_name, payload) values
        ('r1', 'analysis', 'data_pack', null, '{"quarters": 8, "years": 5}'),
        ('r1', 'analysis', 'tool', 'search_fact_sheets',
         '{"arguments": {"query": "x", "ticker": "NVDA", "fiscal_year": 2027, "fiscal_period": "Q2"}}'),
        ('r1', 'analysis', 'tool', 'run_sql', '{"arguments": {"sql": "select * from fct_rolling_volatility"}}')""")
    assert analyses.steps("r1") == ["Collected 8 quarters, 5 full years and market data", "Reading NVDA-2027-Q2",
                                    "Checking volatility"]
