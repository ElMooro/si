"""ops 16018 - the Windows app with no sign-in is live: before any computer is allowed, a stranger, a fresh copy of the app and a
made-up cookie get none of the owner's data. http.client only (jh_pass would add our pass to a urllib question). It allows nothing
and reads no rows: status, size and whether rows came. Findings sealed."""
from pathlib import Path
from urllib.parse import urlsplit
import http.client
import importlib.util
import json
import secrets

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("ops_16016", HERE / "ops_16016_sign_in_lock_phone_and_second_address.py")
p = importlib.util.module_from_spec(spec)
spec.loader.exec_module(p)
SITE, API, PROXY, DESK = "https://justhodl.ai", "https://api.justhodl.ai", p.PROXY, "https://zs7yunic3eb7rupxolif3rfxdq0hlnoa.lambda-url.us-east-1.on.aws"


def ask(url, headers=None, body=None):
    u, last = urlsplit(url), "no answer"
    for _ in range(2):
        c = http.client.HTTPSConnection(u.netloc, timeout=45)
        try:
            h = {"User-Agent": "Mozilla/5.0 JustHodl-ops", **(headers or {})}
            if body is not None:
                h["Content-Type"] = "application/json"
            c.request("GET" if body is None else "POST", (u.path or "/") + ("?" + u.query if u.query else ""), body=None if body is None else json.dumps(body), headers=h)
            r = c.getresponse()
            return r.status, r.read(), r.getheader("Set-Cookie")
        except Exception as e:  # noqa: BLE001
            last = type(e).__name__
        finally:
            c.close()
    return last, b"", None


def work(door, jh):
    say, bad = p.m.say, 0

    def check(name, ok, seen):
        nonlocal bad
        bad += not ok
        say("ok " if ok else "BAD", name, "|", seen)

    app, other = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
    fresh = {"X-JH-App": app}
    forged = {**fresh, "Cookie": door.NAME + "=" + "eyJ2IjoxfQ." + secrets.token_urlsafe(32)}
    stolen = {"X-JH-App": other, "Cookie": door.NAME + "=" + door.cookie_value(300)}
    who = {"stranger": {}, "fresh copy": fresh, "made-up cookie": forged, "a cookie moved to another copy": stolen}
    for host in (SITE, p.TWO):
        s, b, k = ask(host + "/_door/link/open", fresh, {"name": "ops check", "session": True})
        j = json.loads(b or b"{}") if s == 200 else {}
        check("a fresh copy gets a number and nothing else " + host, s == 200 and j.get("linked") is False and len(str(j.get("number", ""))) == 6 and "session" not in j and not k, (s, sorted(j)))
        if host == SITE:
            number = j.get("number")
    for name, h in who.items():
        for path in ("/owner-api/sharadar/board", "/owner-api/sharadar/ticker?t=AAPL&part=prices", "/owner-api/sharadar/rows?table=SF1&t=AAPL&limit=5", "/owner-api/watchlist", "/owner-api/trades"):
            for base in (API, PROXY, SITE + "/_door/p"):
                s, b, _ = ask(base + path, h)
                check(name + " " + base + path, s in (401, 403, 404), (s, len(b)))
        s, b, _ = ask(DESK + "/board", h)
        check(name + " the engine behind", s in (401, 403, 404), (s, len(b)))
        for base in (API, PROXY, SITE + "/_door/p"):
            s, b, _ = ask(base + "/owner-session", h, {"uid": "code"})
            check(name + " asks for a sign-in " + base, s in (401, 403, 404, 405) and b"access_token" not in b, (s, len(b)))
        for what in ("waiting", "answer"):
            s, b, _ = ask(SITE + "/_door/link/" + what, h, {"number": number})
            check(name + " " + what, s in (401, 405), (s, len(b)))
    s, b, k = ask(SITE + "/_door/link/open", fresh, {"name": "ops check", "session": True})
    check("still not allowed at the end", s == 200 and json.loads(b).get("linked") is False and not k, s)
    s, b, _ = ask(SITE + "/_door/link/open", fresh)
    check("reading the address does nothing", s in (404, 405), s)
    return bad


p.work = work
_report = p.m.report
p.m.report = lambda name: _report("ops_16018_no_sign_in_app_strangers")
if __name__ == "__main__":
    p.main()
