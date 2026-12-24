#!/usr/bin/env python3
"""Sign-ins of people who deleted their account on the phone app's chart feed.

  (no word)   every night: the feed has already removed what they wrote and left a note with their sign-in number; this
              deletes the sign-in itself at Supabase, then the note. The owner's sign-in is never touched.
  settings    what the sign-in service allows right now (new accounts, Google, mail check), and whether its mail goes out.
  check       the whole way of a new member over the real addresses, with a made-up account in the feed's test room:
              refused while the room is closed, rules first, in, reads, writes, refused the owner's steps, deletes the
              account, and the sign-in is gone too. Leaves nothing behind.
Prints counts and plain words only: no address, number or key."""
import json
import os
import secrets
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "aws/lambdas/justhodl-community/source"))
SUPA, PUB = "https://bdmjenqcyvzouusfcgow.supabase.co/auth/v1/", "sb_publishable_W6V6OaQ9aXvpVVV9k4Lrpg_pCPuBLvB"
KEY, FN = os.environ.get("SUPABASE_SERVICE_KEY", ""), "justhodl-community"
bad = []


def check(ok, words):
    print(("ok   " if ok else "FAIL ") + words)
    if not ok:
        bad.append(words)
    return ok


def ask(url, body=None, method=None, **h):
    q = urllib.request.Request(url, data=None if body is None else json.dumps(body).encode(), method=method, headers={"Content-Type": "application/json", "User-Agent": "JustHodl feed", **h})
    try:
        r = urllib.request.urlopen(q, timeout=30)
        return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read() or b"{}")
        except ValueError:
            return e.code, {}


def admin(path, body=None, method=None):
    return ask(SUPA + "admin/" + path, body, method, apikey=KEY, **({"Authorization": "Bearer " + KEY} if KEY.count(".") == 2 else {}))


def tools():
    import boto3
    from cf_store import Dynamo
    conf = json.loads(boto3.client("ssm", "us-east-1").get_parameter(Name="/justhodl/community/config", WithDecryption=True)["Parameter"]["Value"])
    return Dynamo(FN, boto3.client("dynamodb", "us-east-1")), conf


def goodbye(db, conf, ns=""):
    rows, n = db.query(ns + "GONE", limit=500), 0
    for g in rows:
        s, u = admin("users/" + g["s"])
        if s == 200 and str(u.get("email") or "").lower() in {o.lower() for o in conf["owners"]}:
            check(False, "a note names the owner's own sign-in: left alone")
            continue
        s = 404 if s == 404 else admin("users/" + g["s"], method="DELETE")[0] if s == 200 else s
        if s in (200, 204, 404):
            db.write([("del", ns + "GONE", g["s"])])
            n += 1
        else:
            check(False, f"the sign-in service answered {s}; tried again tomorrow")
    print(f"{n} of {len(rows)} sign-ins deleted")
    return n


def settings():
    s, j = ask(SUPA + "settings", apikey=PUB)
    ext = j.get("external") or {}
    check(s == 200, f"sign-in service: {s}")
    print("new accounts:", "closed" if j.get("disable_signup") else "open", "| by e-mail:", ext.get("email"), "| Google:", ext.get("google"), "| address checked by mail:", not j.get("mailer_autoconfirm"))


def mail():
    """Does the confirming mail reach a stranger? Asked with Amazon's own test mailbox, which belongs to nobody."""
    word = secrets.token_urlsafe(24)
    s, j = ask(SUPA + "signup", {"email": f"success+{secrets.token_hex(4)}@simulator.amazonses.com", "password": word}, apikey=PUB)
    uid = j.get("id") or (j.get("user") or {}).get("id")
    print("a new account by e-mail:", s, str(j.get("error_code") or j.get("msg") or "the mail went out")[:120])
    if uid and KEY:
        print("cleared:", admin("users/" + uid, method="DELETE")[0])


def way_back(to="https://justhodl.ai/app-return.html"):
    """Does Google's sign-in lead back to the app's page? The service answers with where it will send the person."""
    import base64
    import urllib.parse as U

    class Stay(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *a, **k):
            return None
    try:
        urllib.request.build_opener(Stay).open(urllib.request.Request(SUPA + "authorize?" + U.urlencode({"provider": "google", "redirect_to": to, "code_challenge": "A" * 43, "code_challenge_method": "s256"}), headers={"User-Agent": "JustHodl feed"}), timeout=30)
        at = ""
    except urllib.error.HTTPError as e:
        at = e.headers.get("Location") or ""
    q = U.parse_qs(U.urlsplit(at).query)
    state = (q.get("state") or [""])[0]
    try:
        body = state.split(".")[1]
        back = json.loads(base64.urlsafe_b64decode(body + "=" * (-len(body) % 4))).get("referrer", "")
    except (IndexError, ValueError):
        back = "not told"
    print("Google's sign-in goes to", U.urlsplit(at).hostname, "and comes back to", back)


def whole_way(db, conf):
    import boto3
    import cf_core as C
    url = boto3.client("lambda", "us-east-1").get_function_url_config(FunctionName=FN)["FunctionUrl"]
    tag, word = "feed-test-" + secrets.token_hex(4), secrets.token_urlsafe(24)
    mail = tag + "@example.com"
    room, boss = C.mint(conf["secret"], "room", "test", days=1 / 24), C.mint(conf["secret"], tag + "-owner", "test", days=1 / 24, n="Boss " + tag[-4:], o=1)
    do = lambda op, who="", **a: ask(url, {"op": op, **a}, Authorization="Bearer " + who)
    s, u = admin("users", {"email": mail, "password": word, "email_confirm": True})
    if not check(s in (200, 201) and u.get("id"), f"a made-up account at the sign-in service: {s}"):
        return
    try:
        s, t = ask(SUPA + "token?grant_type=password", {"email": mail, "password": word}, apikey=PUB)
        t = t.get("access_token")
        check(s == 200 and bool(t), "it signs in like anybody")
        s, j = do("hello", token=t)
        check(s == 403 and j.get("error") == "closed", "the real feed is closed to it: " + str(j.get("say")))
        do("joining", boss, mode="closed")
        check(do("hello", token=t, room=room)[1].get("error") == "closed", "so is the test room while it is closed")
        do("joining", boss, mode="open")
        check(do("hello", token=t, room=room)[1].get("error") == "rules", "opened: the rules come first")
        s, j = do("hello", token=t, room=room, agree=C.RULES)
        me = j.get("session", "")
        if not check(s == 200 and not j["me"]["owner"], "then it is in, as an ordinary member"):
            return
        s, p = do("post", me, sym="feed:cpi", view="A test", stance="up", how={"view": "yoy"})
        check(s == 200, "it shares one of the open charts")
        check(do("say", me, id=p["post"]["id"], text="Hello")[0] == 200 and do("up", me, id=p["post"]["id"], on=True)[1].get("up") == 1, "it writes and gives a thumb")
        check(all(do(op, me)[0] == 403 for op in ("desk", "find", "joining", "invite", "ban", "settle")), "the owner's steps are refused to it")
        s, _ = ask("https://justhodl.ai/_door/session", {"access_token": t}, Origin="https://justhodl.ai", **{"X-JH-App": secrets.token_urlsafe(32)})
        check(s in (401, 403), f"the site's own door does not take it as the owner: {s}")
        check(do("erase", me, token=t)[0] == 200 and do("feed", me)[0] == 401, "it deletes its account and is out at once")
        check(not do("feed", boss, sort="new")[1].get("list"), "nothing of it is left on the feed")
        check(goodbye(db, conf, "test/") == 1 and admin("users/" + u["id"])[0] == 404, "and the sign-in itself is gone")
    finally:
        if admin("users/" + u["id"])[0] == 200:
            admin("users/" + u["id"], method="DELETE")
        for k in ("U", "NAME", "PEOPLE", "SET", "R", "GONE", "I"):
            db.clear("test/" + k)
        db.clear("test/U#" + tag + "-owner")
        db.clear("test/DAY#" + time.strftime("%Y-%m-%d", time.gmtime()))


if __name__ == "__main__":
    what = (sys.argv[1:] or ["nightly"])[0]
    if what == "settings":
        settings()
        way_back()
        mail()
    elif not KEY:
        check(False, "the key of the sign-in service is not here")
    elif what == "check":
        settings()
        whole_way(*tools())
    else:
        goodbye(*tools())
    sys.exit(1 if bad else 0)
