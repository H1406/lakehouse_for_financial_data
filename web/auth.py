"""One admin account: Argon2 passwords, server-side sessions, lockout, CSRF.

The cookie holds a random token; the database holds only its SHA-256, so a leaked table cannot be replayed.
The CSRF token is derived from the cookie, so another site (which cannot read the cookie) cannot produce it.
"""

import hashlib
import hmac
import logging
import os
import secrets

from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerifyMismatchError

from web import db

log = logging.getLogger("web.auth")
COOKIE = "session"
MIN_PASSWORD = 14
MAX_FAILURES = 5
HASHER = PasswordHasher()
DUMMY_HASH = HASHER.hash(secrets.token_hex(16))  # verified for unknown users, so timing does not reveal them


class LoginError(Exception):
    """The one message shown for a wrong user, a wrong password or a lockout-free failure."""


class LockedOut(LoginError):
    pass


def _sha(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def csrf_for(cookie: str) -> str:
    return hashlib.sha256(b"csrf:" + cookie.encode()).hexdigest()


def csrf_ok(cookie: str | None, sent: str | None) -> bool:
    return bool(cookie and sent) and hmac.compare_digest(csrf_for(cookie), sent)


def weak(password: str) -> str | None:
    if len(password) < MIN_PASSWORD:
        return f"Use at least {MIN_PASSWORD} characters."
    if len(set(password)) < 5 or "admin" in password.lower():
        return "Choose a less predictable password."
    return None


def bootstrap() -> None:
    """Create the admin on first start. Later starts ignore the environment value."""
    if db.one("select 1 from app.users limit 1"):
        return
    user, password = os.getenv("WEB_ADMIN_USER", "admin"), os.getenv("WEB_ADMIN_PASSWORD", "")
    if problem := weak(password):
        raise SystemExit(f"WEB_ADMIN_PASSWORD is missing or weak: {problem}")
    db.run("insert into app.users (username, password_hash) values (%s, %s) on conflict do nothing",
           (user, HASHER.hash(password)))
    log.info("created admin user %s", user)


def _verify(stored: str, password: str) -> bool:
    try:
        return HASHER.verify(stored, password)
    except (VerifyMismatchError, InvalidHashError):
        return False


def login(username: str, password: str, ip: str) -> str:
    """Return a new session token, or raise LoginError. Every attempt is recorded, never the password."""
    username = username.strip()[:100]
    with db.pool().connection() as conn, conn.transaction():
        # Serialise attempts per IP + user: parallel guesses must not slip past the counter.
        conn.execute("select pg_advisory_xact_lock(hashtext(%s))", (f"login:{ip}:{username}",))
        failures = conn.execute(
            "select count(*) as n from app.login_attempts where ip = %s and username = %s and not ok "
            "and attempted_at > greatest(now() - interval '15 minutes', coalesce((select max(attempted_at) "
            "from app.login_attempts where ip = %s and username = %s and ok), '-infinity'))",
            (ip, username, ip, username)).fetchone()["n"]
        if failures >= MAX_FAILURES:
            log.warning("login blocked user=%s ip=%s", username, ip)
            raise LockedOut("Too many failed logins. Try again in 15 minutes.")
        user = conn.execute("select id, password_hash from app.users where username = %s", (username,)).fetchone()
        ok = _verify(user["password_hash"] if user else DUMMY_HASH, password) and user is not None
        conn.execute("insert into app.login_attempts (username, ip, ok) values (%s, %s, %s)", (username, ip, ok))
        log.info("login ok=%s user=%s ip=%s", ok, username, ip)
        token = secrets.token_urlsafe(32)
        if ok:
            conn.execute("delete from app.sessions where expires_at < now()")
            conn.execute("insert into app.sessions (token_hash, user_id, expires_at) "
                         "values (%s, %s, now() + interval '7 days')", (_sha(token), user["id"]))
    if not ok:  # outside the transaction: raising inside would roll back the recorded attempt
        raise LoginError("Wrong username or password.")
    return token


def session(token: str | None) -> dict | None:
    """The logged-in user, or None. Ends after 12 idle hours or 7 days."""
    if not token:
        return None
    user = db.one("select u.id, u.username, u.must_change_password, "
                  "s.last_seen_at < now() - interval '1 minute' as stale "
                  "from app.sessions s join app.users u on u.id = s.user_id where s.token_hash = %s "
                  "and s.expires_at > now() and s.last_seen_at > now() - interval '12 hours'", (_sha(token),))
    if user and user.pop("stale"):
        db.run("update app.sessions set last_seen_at = now() where token_hash = %s", (_sha(token),))
    return user


def logout(token: str) -> None:
    db.run("delete from app.sessions where token_hash = %s", (_sha(token),))


def set_password(user_id: int, new: str, *, must_change: bool) -> None:
    """Ends every session of the user, including the current one."""
    with db.pool().connection() as conn, conn.transaction():
        conn.execute("update app.users set password_hash = %s, must_change_password = %s, "
                     "password_changed_at = now() where id = %s", (HASHER.hash(new), must_change, user_id))
        conn.execute("delete from app.sessions where user_id = %s", (user_id,))


def change_password(user_id: int, current: str, new: str) -> str | None:
    """None on success, otherwise the message to show."""
    stored = db.one("select password_hash from app.users where id = %s", (user_id,))["password_hash"]
    if not _verify(stored, current):
        return "The current password is wrong."
    if new == current:
        return "The new password must differ from the current one."
    if problem := weak(new):
        return problem
    set_password(user_id, new, must_change=False)
    return None
