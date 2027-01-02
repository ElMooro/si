#!/usr/bin/env python3
"""What does a stranger's own account get from JustHodl? (Khalid, 2026-12-25: "Run the test")

Makes one test account, tries every page, data file and app address as that stranger, deletes that same account and no other, and
counts the accounts. Everything it finds is encrypted to the working session (aws/ops/checks/sealed_report.py); the public log
says only that it ran. `rehearse` behaves as if the lock were on while it is off; `now` asks with nothing special, as anybody can;
`outside` does the same with no account at all, and asks the bucket and the engines' own addresses too.
http.client on purpose: jh_pass would add our own pass to a urllib question."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlsplit
import http.client
import json
import os
import re
import secrets
import sys
import time
import traceback

ROOT = Path(__file__).resolve().parents[1]
for p in ("aws/shared", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
import jh_pass  # noqa: E402
import own_check  # noqa: E402
import sealed_report  # noqa: E402

SUPA, PUB = "https://bdmjenqcyvzouusfcgow.supabase.co/auth/v1/", "sb_publishable_W6V6OaQ9aXvpVVV9k4Lrpg_pCPuBLvB"
HOW = (sys.argv[1:] or ["rehearse"])[0]
KEY, REHEARSE = os.environ.get("SUPABASE_SERVICE_KEY", ""), HOW == "rehearse"
SITE, TWO, API = "https://justhodl.ai", "https://00s.co", "https://api.justhodl.ai"
PROXY, YAHOO = "https://justhodl-data-proxy.raafouis.workers.dev", "https://justhodl-yahoo-proxy.raafouis.workers.dev"
OPEN = {"/robots.txt", "/app-return.html", "/address-return.html", "/_door/status", "/_door/shim.js", "/_door/door.js"}   # open on purpose, no data in them
SKIP = {"node_modules", "tests", "mobile", "desktop", "aws", "cloudflare", "docs", "scripts"}
out = []


def say(*a):
    out.append(" ".join(str(x) for x in a))


def ask(url, headers=None, body=None, method=None, most=3000):
    u, last = urlsplit(url), "no answer"
    for k in range(3):
        c = http.client.HTTPSConnection(u.netloc, timeout=45)
        try:
            h = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/143.0", **own_check.headers(url), **(headers or {})}      # our own check, not a stranger (scripts/stranger_watch.py)
            if body is not None:
                h["Content-Type"] = "application/json"
            c.request(method or ("GET" if body is None else "POST"), (u.path or "/") + ("?" + u.query if u.query else ""), body=None if body is None else json.dumps(body), headers=h)
            r = c.getresponse()
            return r.status, r.read(most), dict((a.lower(), b) for a, b in r.getheaders())
        except Exception as e:  # noqa: BLE001
            last = type(e).__name__
            time.sleep(1 + 2 * k)
        finally:
            c.close()
    return last, b"", {}


def admin(path, body=None, method=None):
    s, b, h = ask(SUPA + "admin/" + path, {"User-Agent": "JustHodl checks", "apikey": KEY, **({"Authorization": "Bearer " + KEY} if KEY.count(".") == 2 else {})}, body, method, most=3000000)
    try:
        return s, json.loads(b or b"{}"), h
    except ValueError:
        return s, {}, h


def look(name, asks, shut=(401, 403, 404, 405)):
    """asks: [(label, url, headers, body)]. Anything answered that is not a refusal is a finding."""
    def one(a):
        s, b, _ = ask(a[1], a[2], a[3])
        return a, s, b
    seen, found = Counter(), []
    with ThreadPoolExecutor(16) as ex:
        for a, s, b in ex.map(one, asks):
            seen[s] += 1
            if s not in shut:
                found.append((a[0], s, len(b), re.sub(r"\s+", " ", b[:160].decode("utf-8", "replace"))))
    say("\n%s: %d asked, %s" % (name, len(asks), dict(seen)))
    for f in found[:25]:
        say("  OPEN" if f[1] == 200 else "  odd ", *f)
    return found


def tour(token):
    on = {"X-JH-Rehearse": jh_pass.value("pass")} if REHEARSE else {}
    say("the lock", "rehearsed as on" if REHEARSE else "as it is now")
    app = secrets.token_urlsafe(32)
    me = {"Authorization": "Bearer " + token}
    kinds = {"browser": {**on, **me}, "Windows or phone app": {**on, **me, "X-JH-App": app}}
    # 1. can the account get in at the door, or allow a computer of its own?
    for host in (SITE, TWO):
        for name, h in kinds.items():
            s, b, k = ask(host + "/_door/session", {**h, "Origin": host}, {"access_token": token})
            say("let in at the door,", host, name, s, "COOKIE" if "set-cookie" in k and "jh_door" in k["set-cookie"] else "no cookie")
        s, b, k = ask(host + "/_door/link/open", {**kinds["Windows or phone app"], "Origin": host}, {"name": "stranger test", "session": True})
        j = json.loads(b or b"{}") if s == 200 else {}
        say("its own computer,", host, s, "ALLOWED" if j.get("linked") else "not allowed", "session" in j)
        for what in ("waiting", "answer", "connected"):
            s, b, _ = ask(host + "/_door/link/" + what, {**kinds["Windows or phone app"], "Origin": host}, {"number": j.get("number"), "id": "A" * 16})
            say("allows a computer by itself,", what, s)
    # 2. every page, 3. every data file, both ways and on both addresses
    pages = sorted(p.relative_to(ROOT).as_posix() for p in list(ROOT.glob("*.html")) + list(ROOT.glob("*/*.html")) if p.relative_to(ROOT).parts[0] not in SKIP)
    files = sorted(set(re.findall(r"data/[A-Za-z0-9_./-]+\.json", (ROOT / "jh-engine-pages.js").read_text())))
    scripts = sorted(p.name for p in ROOT.glob("*.js"))
    found = []
    for name, h in kinds.items():
        found += look("every page, " + name, [(p, SITE + "/" + p, h, None) for p in pages if "/" + p not in OPEN])
        found += look("every script, " + name, [(p, SITE + "/" + p, h, None) for p in scripts])
        found += look("every data file on the site, " + name, [(p, SITE + "/" + p, h, None) for p in files])
        found += look("every data file through the door, " + name, [(p, SITE + "/_door/b/" + p, h, None) for p in files])
        found += look("every data file at the data service, " + name, [(p, PROXY + "/" + p, h, None) for p in files])
        found += look("the second address, " + name, [(p, TWO + "/" + p, h, None) for p in pages[::12] + files[::20]])
    # 4. what the pages and the apps ask for beside the files, the owner's own things among them
    calls = ["/owner-api/sharadar/board", "/owner-api/sharadar/ticker?t=AAPL&part=prices", "/owner-api/sharadar/rows?table=SF1&t=AAPL&limit=5", "/owner-api/watchlist", "/owner-api/trades",
             "/private-artifact?kind=portfolio", "/userdata/self", "/userstore/self", "/brain", "/brain-debug", "/journal", "/workspace/home", "/admin/users", "/admin/owner", "/plan/self",
             "/quotes?symbols=SPY", "/yf-ohlc?symbol=SPY", "/fred?id=DGS10", "/ohlc?symbol=SPY", "/fmp?path=quote/SPY", "/news?symbol=SPY", "/fundamentals?symbol=AAPL",
             "/symsearch?q=spy", "/series?id=fred:DGS10", "/quote?symbol=SPY", "/tv-search?text=spy", "/api/v1/", "/gov", "/ai/status", "/stream", "/"]
    for name, h in kinds.items():
        for base in (PROXY, API, SITE + "/_door/p", SITE + "/_door/a", TWO + "/_door/p"):
            found += look("calls at %s, %s" % (base, name), [(c, base + c, h, None) for c in calls])
        found += look("asks for the owner's sign-in, " + name, [(b, b + "/owner-session", h, {"uid": "code"}) for b in (PROXY, API, SITE + "/_door/p")])
        found += look("old price proxy, " + name, [(c, YAHOO + c, h, None) for c in ("/", "/v8/finance/chart/SPY")])
    # 5. the owner's own things with no rehearsal at all: shut to this account whether the lock is on or off
    bare = [c for c in calls if c.startswith(("/owner-api", "/private-artifact", "/admin", "/brain-debug"))]
    found += look("the owner's own things, lock as it is now", [(c, b + c, me, None) for b in (PROXY, API) for c in bare])
    # 6. the bucket itself, and the engines at their own addresses
    if not REHEARSE:
        bucket = "https://justhodl-dashboard-live.s3.us-east-1.amazonaws.com/"
        found += look("every data file at the bucket", [(p, bucket + p, None, None) for p in files])
        found += look("the bucket with a made-up word", [(p, bucket + p, {"Referer": SITE + "/"}, None) for p in files[::20]] + [("list", bucket + "?list-type=2", None, None)])
        found += look("engines at their own addresses", [(i, "https://%s.lambda-url.us-east-1.on.aws/" % i, {"Origin": SITE}, None) for i in sorted(jh_pass.ENGINES) if len(i) > 20])
        look("open on purpose: installer and update feeds", [(p, bucket + p, None, None) for p in ("data/desktop/latest.yml", "data/desktop/JustHodl-Setup.exe")])
    say("\nanswered with something:", sum(f[1] == 200 for f in found), "| odd answers:", sum(f[1] != 200 for f in found))


def main():
    made, word = None, secrets.token_urlsafe(24)
    mail = "stranger-test-%s@example.com" % secrets.token_hex(4)
    try:
        s, b, _ = ask(SUPA + "settings", {"apikey": PUB})
        j = json.loads(b or b"{}")
        say("new accounts:", "closed" if j.get("disable_signup") else "OPEN", "| ways in:", sorted(k for k, v in (j.get("external") or {}).items() if v))
        if HOW == "outside":
            return tour("nobody")
        s, u, _ = admin("users", {"email": mail, "password": word, "email_confirm": True})
        made = u.get("id")
        say("the test account:", s, bool(made))
        if made:
            s, b, _ = ask(SUPA + "token?grant_type=password", {"apikey": PUB}, {"email": mail, "password": word})
            token = json.loads(b or b"{}").get("access_token") if s == 200 else None
            say("it signs in like anybody:", s, bool(token))
            if token:
                tour(token)
    except Exception:  # noqa: BLE001
        say("stopped", traceback.format_exc()[-1200:])
    finally:
        if made:                                                         # this account and no other: by its number, and only under the test's own name
            s, u, _ = admin("users/" + made)
            if s == 200 and u.get("email") == mail:
                say("\nthe test account deleted:", admin("users/" + made, method="DELETE")[0], "| asked again:", admin("users/" + made)[0])
        people, page = [], 1 if HOW != "outside" else 50
        while page < 50:
            s, j, _ = admin("users?per_page=200&page=%d" % page)
            got = j.get("users") or []
            people += [(x.get("created_at") or "")[:10] for x in got]
            if s != 200 or len(got) < 200:
                break
            page += 1
        if HOW != "outside":
            say("accounts now:", len(people), "| made since Dec 23:", sum(d >= "2026-12-23" for d in people), "| still one of ours:", "none left" if made and admin("users/" + made)[0] == 404 else "CHECK")
        print("The test ran. What it found is encrypted below.")
        print(sealed_report.seal("\n".join(out)))


if __name__ == "__main__":
    if not KEY:
        sys.exit("the key of the sign-in service is not here")
    main()
