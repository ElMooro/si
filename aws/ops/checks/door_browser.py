"""A signed-in browser for proofs on the runner, now that justhodl.ai has a sign-in (Khalid, 2026-12-23: "Yes, add a
sign-in").

    from door_browser import cookie, headers_for
    context.add_cookies([cookie()])                     # the owner's cookie, good for one hour
    context.route("**/*", as_the_app())                 # our own addresses are told this is the app (sync Playwright)

The cookie is made from the service secret exactly as the Worker makes it (door-pass.js mint). Nothing here prints a
value, and the rehearsal header goes only to our own addresses."""
import base64
import hashlib
import hmac
import json
import os
import re
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "shared"))
import jh_pass  # noqa: E402

NAME = "__Secure-jh_door"
OURS = re.compile(r"^https://(?:(?:www\.|api\.)?justhodl\.ai|justhodl-(?:data|ai)-proxy\.raafouis\.workers\.dev)(?=[/?#]|$)", re.I)


def _b64(raw):
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


APP = _b64(os.urandom(32))                              # this run's own app key: a cookie opens nothing without it


def cookie_value(seconds=3600, uid="proof", epoch=10 ** 9, app=APP):
    """`epoch` is above any round, so signing every device out does not stop a running proof."""
    now = int(time.time())
    body = _b64(json.dumps({"v": 1, "uid": uid, "d": _b64(hashlib.sha256(("jh-app:" + app).encode()).digest()), "iat": now, "exp": now + seconds, "ep": epoch}, separators=(",", ":")).encode())
    key = jh_pass.value("key")
    if not key:
        raise RuntimeError("no service secret, so no cookie")
    return body + "." + _b64(hmac.new(key.encode(), ("door:" + body).encode(), hashlib.sha256).digest())


def cookie(seconds=3600):
    return {"name": NAME, "value": cookie_value(seconds), "domain": "justhodl.ai", "path": "/", "secure": True, "httpOnly": True, "sameSite": "Lax"}


def headers_for(url, rehearse=False, app=True):
    """What the app sends, and only to our own addresses. rehearse: behave as if the door were on while it is off."""
    if not OURS.match(url):
        return {}
    return {**({"x-jh-app": APP} if app else {}), **({"x-jh-rehearse": jh_pass.value("pass")} if rehearse else {})}


def as_the_app(rehearse=False):
    def go(route):
        extra = headers_for(route.request.url, rehearse)
        route.continue_(headers={**route.request.headers, **extra}) if extra else route.continue_()
    return go


def mask():
    """GitHub hides these from its public log even if something prints them by accident."""
    for use in ("key", "pass", "bucket"):
        got = jh_pass.value(use)
        if got:
            print("::add-mask::" + got)
