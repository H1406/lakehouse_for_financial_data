"""Lock-out recovery, from an SSM session on the server:

    docker compose ... exec web python -m web.admin reset-password

Prints a one-time password; the next login must change it.
"""

import secrets
import sys

from web import auth, db

if __name__ == "__main__":
    if sys.argv[1:] != ["reset-password"]:
        sys.exit(__doc__)
    user = db.one("select id, username from app.users order by id limit 1")
    if not user:
        sys.exit("No user yet: start the web app once.")
    password = secrets.token_urlsafe(18)
    auth.set_password(user["id"], password, must_change=True)
    db.run("delete from app.login_attempts where username = %s and not ok", (user["username"],))
    print(f"user: {user['username']}\none-time password: {password}")
