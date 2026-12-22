import re

import pytest

from web import auth, main
from web.tests.conftest import PASSWORD, csrf_in, do_login


def test_every_route_needs_a_session(anon):
    checked = 0
    for route in main.app.routes:
        path = re.sub(r"\{\w+\}", "1", route.path)
        if route.path in main.PUBLIC or route.path.startswith("/static"):
            continue
        for method in route.methods - {"HEAD"}:
            r = anon.request(method, path)
            assert r.status_code == 401 if path.startswith("/api/") else (
                r.status_code == 303 and r.headers["location"] == "/login"), (method, path, r.status_code)
            checked += 1
    assert checked > 25


def test_first_login_forces_a_password_change(anon):
    do_login(anon, "first-time-secret-1")
    assert anon.get("/companies").headers["location"] == "/account/password"
    assert anon.get("/api/symbols").status_code == 403
    assert anon.get("/auth/check").status_code == 303  # so Airflow and Grafana stay closed too


def test_password_change_ends_all_sessions_and_the_old_password(client):
    old_cookie = client.cookies["session"]
    token = csrf_in(client.get("/account/password").text)
    new = "another-long-secret-3"
    client.post("/account/password", data={"current": PASSWORD, "new": new, "repeat": new, "csrf": token})
    client.cookies.set("session", old_cookie)
    assert client.get("/api/symbols").status_code == 401
    assert do_login(client, PASSWORD).status_code == 401
    assert do_login(client, new).status_code == 303


def test_lockout_after_five_failures_with_one_message(anon):
    texts = set()
    for i in range(5):
        r = do_login(anon, "wrong-password-xx", user="admin" if i % 2 else "admin")
        assert r.status_code == 401
        texts.add(re.search(r'role="alert">([^<]+)', r.text)[1])
    texts.add(re.search(r'role="alert">([^<]+)', do_login(anon, "x", user="nobody").text)[1])
    assert len(texts) == 1  # wrong user and wrong password look the same
    assert do_login(anon, "first-time-secret-1").status_code == 429  # even the right password waits


def test_csrf(client):
    del client.headers["X-CSRF-Token"]
    assert client.post("/api/analyses", json={"ticker": "TEST"}).status_code == 403
    assert client.post("/logout", data={"csrf": "0" * 64}).status_code == 403
    assert client.post("/login", data={"username": "admin", "password": PASSWORD}).status_code == 403


def test_logout_deletes_the_session_on_the_server(client):
    cookie = client.cookies["session"]
    client.post("/logout", data={"csrf": auth.csrf_for(cookie)})
    client.cookies.set("session", cookie)
    assert client.get("/api/symbols").status_code == 401


def test_idle_session_ends(client, admin):
    admin.execute("update app.sessions set last_seen_at = now() - interval '13 hours'")
    assert client.get("/api/symbols").status_code == 401


@pytest.mark.parametrize("bad", ["", "admin", "short", "aaaaaaaaaaaaaaaaaa", "administrator-1234"])
def test_weak_bootstrap_password_is_refused(clean, monkeypatch, bad):
    monkeypatch.setenv("WEB_ADMIN_PASSWORD", bad)
    with pytest.raises(SystemExit):
        auth.bootstrap()


def test_headers_and_error_shape(client):
    r = client.get("/api/bars/NOPE")
    assert r.status_code == 404 and set(r.json()) == {"error", "request_id"}
    assert "script-src 'self'" in r.headers["content-security-policy"]
    assert client.get("/api/bars/TEST?interval=2D").status_code == 400
