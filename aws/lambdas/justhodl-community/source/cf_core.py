"""The chart feed: who is in, what they see, and what each step does. No network in here except through what is handed in.

A room keeps its things apart from every other: 'main' is the real feed, 'test' is only for tests, which empty it afterwards.
Joining is closed until the owner opens it in the app: to people with a one-time code from him, or to anyone who signs up
(his word of 2026-12-24: "Anyone who signs up"). A member reaches this feed and nothing else of the system. Members send no
pictures: their chart travels as a recipe (which open chart, which drawings) and every phone draws it itself."""
import base64
import gzip
import hashlib
import hmac
import json
import re
import secrets
import time

from cf_rights import judge_all
from cf_store import Conflict

RANK = 10 ** 11            # thumbs up first, then the newer chart: rank = thumbs * RANK + second it was posted
SESSION_D, CODE_D, KEEP_NEWS_D = 60, 14, 30
SPAN = {"day": 86400, "week": 7 * 86400, "month": 31 * 86400}
HIDE_AT = 3                # this many people reported it: out of sight until the owner looked
DAY_MOST = {"join": 300, "post": 600, "say": 8000}          # a whole day of everybody together: a flood stops here
RULES = "2026-12"
WHY = ("spam", "abuse", "advice", "other")
LIMITS = {"post": (20, 86400), "say": (30, 60), "up": (60, 60), "answer": (60, 60), "report": (20, 3600), "rename": (10, 86400), "find": (30, 60), "trace": (40, 3600)}


class No(Exception):
    def __init__(self, status, error, say):
        super().__init__(say)
        self.status, self.error, self.say = status, error, say


b64 = lambda b: base64.urlsafe_b64encode(b).decode().rstrip("=")
unb64 = lambda s: base64.urlsafe_b64decode(s + "=" * (-len(s) % 4))


def mint(secret, who, room="main", now=None, days=SESSION_D, **more):
    body = b64(json.dumps({"p": who, "r": room, "x": int((now or time.time()) + days * 86400), **more}, separators=(",", ":")).encode())
    return body + "." + b64(hmac.new(secret.encode(), body.encode(), hashlib.sha256).digest())


def read(secret, token, now=None):
    try:
        body, sig = str(token or "").split(".")
        if not hmac.compare_digest(unb64(sig), hmac.new(secret.encode(), body.encode(), hashlib.sha256).digest()):
            return None
        d = json.loads(unb64(body))
        return d if d["x"] > (now or time.time()) and d["r"] in ("main", "test") else None
    except (ValueError, KeyError, TypeError):
        return None


def text(v, most, lines=True):
    v = re.sub(r"[\x00-\x08\x0b-\x1f\x7f\u200b\u200c\u200e\u200f\u202a-\u202e\u2066-\u2069]", "", str(v if v is not None else ""))
    v = re.sub(r"\n{3,}", "\n\n", v) if lines else re.sub(r"\s+", " ", v)
    return v.strip()[:most]


def number(v):
    return v if isinstance(v, (int, float)) and not isinstance(v, bool) and abs(v) < 1e15 and v == v else None


def recipe(v):
    """How a member's chart is drawn: known words and numbers only, so nothing else can travel in it."""
    v = v if isinstance(v, dict) else {}
    word = lambda x, ok, dflt: x if x in ok else dflt
    out = {"iv": word(v.get("iv"), ("1d", "1w", "1M"), "1d"), "r": word(v.get("r"), ("1M", "3M", "1Y", "5Y", "All"), "1Y"), "style": word(v.get("style"), ("candle", "hollow", "heikin", "bars", "line", "area"), "line"),
           "view": word(v.get("view"), ("px", "pct", "yoy"), "px"), "log": v.get("log") is True, "inds": [i for i in (v.get("inds") or [])[:8] if i in ("vol", "ma", "ema", "bb", "pat", "rsi", "macd")], "ink": []}
    for d in (v.get("ink") or [])[:40]:
        if not isinstance(d, dict) or d.get("k") not in ("line", "level", "zone", "arrow", "fib", "free", "text"):
            continue
        pts = [{"t": number(x.get("t")), "p": number(x.get("p"))} for x in (d.get("p") or [])[:200] if isinstance(x, dict)]
        if not pts or any(x["t"] is None or x["p"] is None for x in pts):
            continue
        out["ink"].append({"k": d["k"], "p": pts, "c": d["c"] if re.match(r"^#[0-9a-fA-F]{6}$", str(d.get("c"))) else "#e9bd62", **({"t": text(d.get("t"), 40, False)} if d["k"] == "text" else {})})
    return out


class Floor:
    def __init__(self, store, secret, owners=(), verify=None, fred=None, now=time.time, calendar=None, past=None):
        self.db, self.secret, self.owners = store, secret, {o.strip().lower() for o in owners if o.strip()}
        self.verify, self.fred, self.now = verify, fred or (lambda: None), now
        self.calendar, self.past = calendar, past

    # ---------- the door ----------
    def handle(self, body, bearer=""):
        op = str(body.get("op") or "")
        if op == "hello":
            return self.hello(body)
        s = read(self.secret, bearer, self.now())
        if not s:
            raise No(401, "session", "Sign in again.")
        self.ns = "" if s["r"] == "main" else s["r"] + "/"
        me = self.db.get(self.ns + "U", s["p"])
        if not me and s["r"] == "test" and s.get("n"):
            me = {"k": self.ns + "U", "s": s["p"], "name": s.get("n") or s["p"], "feed": self.ns + "PEOPLE", "at": int(self.now() * 1000), "owner": bool(s.get("o"))}
            self.db.put(me)
            self.count(1)
        if not me:
            raise No(401, "session", "Sign in again.")
        if me.get("out"):
            raise No(403, "out", "You no longer have access to this feed.")
        self.me, self.pid, self.owner = me, me["s"], bool(me.get("owner"))
        f = getattr(self, "op_" + op, None) if re.match(r"^[a-z]{2,10}$", op) else None
        if not f:
            raise No(400, "op", "This app is out of date. Update it and try again.")
        if op in LIMITS:
            self.pace(op)
        return f(body)

    def pace(self, op):
        most, secs = LIMITS[op]
        slot = int(self.now() // secs)
        key = (self.ns + "U#" + self.pid, f"pace#{op}#{slot}")
        try:
            self.db.write([("upd", *key, {"add": {"n": 1}, "set": {"ttl": int(self.now()) + secs * 2}})])
        except Conflict:
            self.db.put({"k": key[0], "s": key[1], "n": 1, "ttl": int(self.now()) + secs * 2})
        if (self.db.get(*key) or {}).get("n", 0) > most:
            raise No(429, "pace", "That was a lot at once. Try again in a little while.")

    def day(self, what):
        """One more of these today, for everybody together."""
        d = time.strftime("%Y-%m-%d", time.gmtime(self.now()))
        k, ttl = self.ns + "DAY#" + d, int(self.now()) + 3 * 86400
        try:
            self.db.write([("upd", k, what, {"add": {"n": 1}})])
        except Conflict:
            self.db.put({"k": k, "s": what, "n": 1, "ttl": ttl})
        if (self.db.get(k, what) or {}).get("n", 0) > DAY_MOST[what]:
            raise No(429, "full", "The feed is very busy today. Try again tomorrow.")

    def settings(self):
        return self.db.get(self.ns + "SET", "set") or {"joining": "closed"}

    def person(self, token):
        u = self.verify(str(token or "")) if self.verify else None
        if not u or not u.get("id"):
            raise No(401, "signin", "Sign in again.")
        return u, b64(hmac.new(self.secret.encode(), ("u:" + u["id"]).encode(), hashlib.sha256).digest())[:12]

    def hello(self, b):
        ticket = read(self.secret, b.get("room"), self.now()) if b.get("room") else None      # only the tests can make one
        self.ns = ticket["r"] + "/" if ticket and ticket["r"] != "main" and ticket["p"] == "room" else ""
        u, pid = self.person(b.get("token"))
        owner = bool(u.get("confirmed")) and str(u.get("email") or "").lower() in self.owners
        me = self.db.get(self.ns + "U", pid)
        if me and me.get("out") and not owner:
            raise No(403, "out", "You no longer have access to this feed.")
        if me and owner and (not me.get("owner") or me.get("out")):
            me = {**me, "owner": True, "out": None}
            self.db.put(me)
        if not me:
            mode, code, inv = self.settings()["joining"], re.sub(r"[^A-Z0-9]", "", str(b.get("invite") or "").upper()), None
            if not owner:
                if mode not in ("invite", "open"):
                    raise No(403, "closed", "This feed is private. Nobody can join right now.")
                if not u.get("confirmed"):
                    raise No(403, "confirm", "Confirm your e-mail address first: open the link in the mail we sent you.")
                if mode == "invite":
                    inv = self.db.get(self.ns + "I", code) if code else None
                    if not code:
                        raise No(403, "code", "Ask the owner of the feed for a code, then type it here.")
                    if not inv or inv.get("used") or inv["ends"] < self.now() * 1000:
                        raise No(403, "code", "That code doesn't work. Ask for a new one.")
                if b.get("agree") != RULES:
                    raise No(409, "rules", "Read the rules of the feed first.")
                self.day("join")
            now, name = int(self.now() * 1000), text(u.get("name"), 24, False)
            name = name if len(name) > 1 and "@" not in name else "Member"
            for _ in range(6):
                name = self.free_name(name)
                me = {"k": self.ns + "U", "s": pid, "feed": self.ns + "PEOPLE", "name": name, "at": now, "owner": owner or None, "rules": None if owner else RULES}
                ops = [("new", me), ("new", {"k": self.ns + "NAME", "s": name.lower(), "p": pid})]
                if inv:
                    ops.append(("upd", self.ns + "I", code, {"set": {"used": name}, "want": {"used": None}}))
                try:
                    self.db.write(ops)
                    self.count(1)
                    break
                except Conflict:
                    if inv and (self.db.get(self.ns + "I", code) or {}).get("used"):
                        raise No(403, "code", "That code was used already. Ask for a new one.")
                    if self.db.get(self.ns + "U", pid):           # two starts at once: the other one put it in
                        me = self.db.get(self.ns + "U", pid)
                        break
            else:
                raise No(503, "busy", "Try again in a moment.")
        self.me, self.pid, self.owner = me, pid, bool(me.get("owner"))
        return {"session": mint(self.secret, pid, "test" if self.ns else "main", now=self.now()), "me": self.card()}

    def count(self, d):
        try:
            self.db.write([("upd", self.ns + "SET", "people", {"add": {"n": d}})])
        except Conflict:
            self.db.put({"k": self.ns + "SET", "s": "people", "n": max(0, d)})

    def free_name(self, name):
        if not self.db.get(self.ns + "NAME", name.lower()):
            return name
        for i in range(2, 9):
            if not self.db.get(self.ns + "NAME", f"{name[:20]} {i}".lower()):
                return f"{name[:20]} {i}"
        return f"{name[:18]} {secrets.randbelow(90000) + 10000}"

    def card(self):
        s = self.settings()
        return {"id": self.pid, "name": self.me["name"], "owner": self.owner, "alone": s["joining"] == "closed" and (self.db.get(self.ns + "SET", "people") or {}).get("n", 1) < 2, **({"joining": s["joining"]} if self.owner else {})}

    def op_me(self, b):
        return {"me": self.card()}

    def op_rename(self, b):
        n = text(b.get("name"), 24, False)
        if len(n) < 2 or "@" in n:
            raise No(400, "name", "Use 2 to 24 letters, and no e-mail address.")
        if n.lower() != self.me["name"].lower():
            try:
                self.db.write([("new", {"k": self.ns + "NAME", "s": n.lower(), "p": self.pid}), ("del", self.ns + "NAME", self.me["name"].lower()), ("upd", self.ns + "U", self.pid, {"set": {"name": n}})])
            except Conflict:
                raise No(400, "name", "Somebody on the feed has that name.")
        else:
            self.db.write([("upd", self.ns + "U", self.pid, {"set": {"name": n}})])
        self.me["name"] = n
        return {"me": self.card()}

    # ---------- charts ----------
    def blocked(self):
        return {i["s"][2:] for i in self.db.query(self.ns + "U#" + self.pid, "B#", limit=1000)}

    def sees(self, x):
        return x.get("flags", 0) < HIDE_AT or x.get("kept") or x["by"] == self.pid or self.owner

    def post_of(self, id):
        p = self.db.get(self.ns + "P#" + str(id or ""), "post") if re.match(r"^[A-Za-z0-9_-]{6,30}$", str(id or "")) else None
        if not p or not self.sees(p):
            raise No(404, "gone", "This chart was removed.")
        return p

    def names(self, pids):
        got = self.db.many([(self.ns + "U", p) for p in pids])
        return {p: got.get((self.ns + "U", p), {}).get("name", "Somebody") for p in pids}

    def show(self, posts):
        ids, mine = [p["k"] for p in posts], {}
        if ids:
            mine = self.db.many([x for k in ids for x in ((k, "V#" + self.pid), (k, "A#" + self.pid))])
        names, now = self.names({p["by"] for p in posts}), int(self.now() * 1000)
        out = []
        for p in posts:
            own, sv, a = p["by"] == self.pid, p.get("sv"), mine.get((p["k"], "A#" + self.pid))
            o = {"id": p["k"].split("P#")[1], "by": {"id": p["by"], "name": names[p["by"]]}, "at": p["at"], "sym": p["sym"], "name": p.get("name", ""), "view": p.get("view", ""), "stance": p["stance"],
                 "lv": p.get("lv") or {}, "px": p.get("px") if own or p.get("open") else None, "r": p.get("r", ""), "up": p["up"], "mine": (p["k"], "V#" + self.pid) in mine, "talk": p.get("talk", 0)}
            if p.get("w"):
                if own or p.get("open"):
                    o["pic"] = {"w": p["w"], "h": p["h"]}
                    if p.get("open"):
                        o["src"] = p["open"]
                else:
                    o["held"] = "The price picture is licensed to its author only. The view, survey and chat are open."
            if p.get("how"):
                o["how"] = p["how"]
            if own or self.owner:
                o["hidden"] = p.get("flags", 0) >= HIDE_AT and not p.get("kept")
            if sv:
                o["sv"] = {"q": sv["q"], "o": sv["o"], "n": [p.get(f"n{i}", 0) for i in range(len(sv["o"]))], "mine": a["a"] if a else None, "ends": sv["ends"], "over": sv["ends"] < now}
            out.append(o)
        return out

    def op_feed(self, b):
        sort, span, n = b.get("sort"), b.get("span"), max(1, min(20, int(number(b.get("n")) or 12)))
        feed, off, out, more = self.ns + "F", self.blocked(), [], None
        since = int((self.now() - SPAN[span]) * 1000) if span in SPAN and sort != "new" else 0
        if sort == "new" or (sort == "top" and not since):
            try:
                start = json.loads(unb64(b["after"])) if b.get("after") else None
                if start and (start.get("feed") != feed or not str(start.get("k", "")).startswith(self.ns + "P#")):
                    start = None
            except (ValueError, AttributeError):
                start = None
            for _ in range(6):
                got, start = self.db.feed(feed, "at" if sort == "new" else "rank", limit=n, start=start)
                out += [p for p in got if p["by"] not in off and self.sees(p)]
                if not start or len(out) >= n:
                    break
            more = b64(json.dumps(start).encode()) if start else None
        else:
            got, start = self.db.feed(feed, "at", since=since, limit=100)
            while start and len(got) < 500:
                add, start = self.db.feed(feed, "at", since=since, limit=100, start=start)
                got += add
            got = [p for p in got if p["by"] not in off and self.sees(p)]
            got.sort(key=(lambda p: (-p.get("talk", 0), -p["rank"])) if sort == "talk" else (lambda p: -p["rank"]))
            i = int(b["after"]) if str(b.get("after") or "").isdigit() else 0
            out, more = got[i:i + n], str(i + n) if len(got) > i + n else None
        return {"list": self.show(out), "more": more}

    def op_post(self, b):
        sym, view = text(b.get("sym"), 80, False), text(b.get("view"), 1500)
        if not sym:
            raise No(400, "sym", "This chart has no symbol.")
        pic, w, h, kind = b.get("pic"), int(number(b.get("w")) or 0), int(number(b.get("h")) or 0), b.get("type")
        raw, how = None, None
        if sym.startswith("feed:"):
            it = self.db.get("OPEN", sym[5:])
            if not it:
                raise No(400, "sym", "That chart is not on the feed's list.")
            how, pic = {**recipe(b.get("how")), "name": it["name"], "src": it["src"]}, None
        elif not self.owner:                     # a stock or fund: the member's own words and levels. Its prices are nobody's to show here
            sym = sym.upper()
            if not re.match(r"^[A-Z]{1,5}([.-][A-Z]{1,2})?$", sym):
                raise No(400, "sym", "Pick a chart from the feed's list, or type the ticker of a US stock or fund.")
            if pic:
                raise No(400, "pic", "Pictures of prices can't be shared here. Your words can.")
            if not view:
                raise No(400, "empty", "Write what you see first.")
        if pic:
            try:
                raw = base64.b64decode(pic, validate=True)
            except ValueError:
                raw = b""
            good = (kind == "image/webp" and raw[:4] == b"RIFF" and raw[8:12] == b"WEBP") or (kind == "image/jpeg" and raw[:2] == b"\xff\xd8") or (kind == "image/png" and raw[:8] == b"\x89PNG\r\n\x1a\n")
            if not good or len(raw) > 380000 or not (200 <= w <= 2400 and 200 <= h <= 3200):
                raise No(400, "pic", "The picture could not be used. Try again.")
        if not raw and not how and not view:
            raise No(400, "empty", "Write what you see first.")
        also = [text(x, 80, False) for x in (b.get("also") or [])[:8] if isinstance(x, str)]
        credit = judge_all([sym, *also], self.fred(), self.now()) if raw else None
        if not self.owner:
            self.day("post")
        now = int(self.now() * 1000)
        id = secrets.token_urlsafe(9)
        key = self.ns + "P#" + id
        p = {"k": key, "s": "post", "feed": self.ns + "F", "by": self.pid, "who": self.ns + self.pid, "how": how, "at": now, "rank": now // 1000, "up": 0, "talk": 0, "sym": sym, "name": how["name"] if how else text(b.get("name"), 90, False) if self.owner else sym, "view": view,
             "stance": b.get("stance") if b.get("stance") in ("up", "dn", "flat") else "flat", "px": number(b.get("px")) if self.owner or how else None, "r": text(b.get("r"), 6, False) if self.owner or how else "", "w": w if raw else None, "h": h if raw else None, "open": credit,
             "lv": {k: v for k in ("entry", "target", "stop") if (v := number((b.get("lv") or {}).get(k))) is not None}}
        sv = b.get("sv")
        if sv:
            o = [t for t in (text(x, 40, False) for x in (sv.get("o") or [])[:5]) if t]
            q = text(sv.get("q"), 120, False)
            if not q or len(o) < 2 or len(set(o)) != len(o):
                raise No(400, "survey", "A survey needs a question and at least two different answers.")
            p["sv"] = {"q": q, "o": o, "ends": now + int(max(1, min(2160, number(sv.get("hours")) or 168)) * 3600000)}
            p.update({f"n{i}": 0 for i in range(len(o))})
        ops = [("new", p)]
        if raw:
            ops.append(("new", {"k": key, "s": "pic", "type": kind, "data": raw}))
        self.db.write(ops)
        return {"post": self.show([p])[0]}

    def op_get(self, b):
        return {"post": self.show([self.post_of(b.get("id"))])[0]}

    def op_pic(self, b):
        p = self.post_of(b.get("id"))
        if not (p["by"] == self.pid or p.get("open")):
            raise No(403, "held", "This picture is licensed to its author only.")
        i = self.db.get(p["k"], "pic")
        if not i:
            raise No(404, "gone", "This chart has no picture.")
        return {"type": i["type"], "data": base64.b64encode(i["data"]).decode()}

    def op_remove(self, b):
        p = self.post_of(b.get("id"))
        if p["by"] != self.pid and not self.owner:
            raise No(403, "own", "Only its author can remove it.")
        self.db.clear(p["k"])
        return {"ok": True}

    # ---------- thumbs up, survey ----------
    def op_up(self, b):
        p, on = self.post_of(b.get("id")), bool(b.get("on"))
        v, d = (p["k"], "V#" + self.pid), 1 if on else -1
        add = ("upd", p["k"], "post", {"add": {"up": d, "rank": d * RANK}})
        try:
            self.db.write([("new", {"k": v[0], "s": v[1], "who": self.ns + self.pid, "at": int(self.now())}) if on else ("mustdel", *v), add])
        except Conflict:
            pass                                    # already so: a second tap that came late
        p = self.post_of(b.get("id"))
        return {"up": p["up"], "mine": self.db.get(*v) is not None}

    def op_answer(self, b):
        p, k = self.post_of(b.get("id")), b.get("k")
        sv = p.get("sv")
        if not sv or not isinstance(k, int) or isinstance(k, bool) or not 0 <= k < len(sv["o"]):
            raise No(400, "survey", "This chart has no such answer.")
        if sv["ends"] < self.now() * 1000:
            raise No(400, "over", "This survey is closed.")
        key = (p["k"], "A#" + self.pid)
        for _ in range(3):
            was = self.db.get(*key)
            if was and was["a"] == k:
                break
            try:
                if was:
                    self.db.write([("upd", *key, {"set": {"a": k}, "want": {"a": was["a"]}}), ("upd", p["k"], "post", {"add": {f"n{was['a']}": -1, f"n{k}": 1}})])
                else:
                    self.db.write([("new", {"k": key[0], "s": key[1], "who": self.ns + self.pid, "a": k}), ("upd", p["k"], "post", {"add": {f"n{k}": 1}})])
                break
            except Conflict:
                continue
        s = self.show([self.post_of(b.get("id"))])[0]["sv"]
        return {"n": s["n"], "mine": s["mine"]}

    # ---------- chat ----------
    def msgs(self, k, rows):
        """Messages as the app shows them. A reply names the message it answers, read now: a deleted one is not quoted."""
        told = self.db.many([(k, "M#" + m["re"]) for m in rows if m.get("re")])
        old = {x["s"][2:]: x for x in told.values() if not x.get("gone") and self.sees(x)}
        names = self.names({m["by"] for m in [*rows, *old.values()] if m.get("by")})
        out = []
        for m in rows:
            gone, r = bool(m.get("gone")) or not self.sees(m), old.get(m.get("re"))
            out.append({"id": m["s"][2:], "by": {"id": m.get("by") or "", "name": names.get(m.get("by"), "Somebody")}, "at": m["at"], "text": "" if gone else m.get("text", ""), **({"gone": True} if gone else {}),
                        **({"re": {"id": m["re"], "name": names[r["by"]] if r else "", "text": r["text"][:120] if r else "Deleted message"}} if m.get("re") and not gone else {})})
        return out

    def op_talk(self, b):
        p, after = self.post_of(b.get("id")), str(b.get("after") or "")
        off = self.blocked()
        if re.match(r"^\d{13}$", after):              # what changed since: new messages, and removed ones by their mark
            got = self.db.query(p["k"], "C#", after="C#" + after, limit=300)
            keys = list(dict.fromkeys((p["k"], c["m"]) for c in got))
            rows = sorted(self.db.many(keys).values(), key=lambda m: m["s"])
        else:
            rows = [m for m in reversed(self.db.query(p["k"], "M#", limit=200, desc=True)) if not m.get("gone") and self.sees(m)]
        now = int(self.now() * 1000)
        return {"list": self.msgs(p["k"], [m for m in rows if m.get("by") not in off]), "at": str(now - 3000), "n": p.get("talk", 0)}

    def op_say(self, b):
        p, t, now = self.post_of(b.get("id")), text(b.get("text"), 1000), int(self.now() * 1000)
        if not t:
            raise No(400, "empty", "Write something first.")
        if not self.owner:
            self.day("say")
        re_, to = None, {p["by"]}
        if b.get("re"):
            r = self.db.get(p["k"], "M#" + str(b["re"])[:40])
            if r and not r.get("gone"):
                re_ = r["s"][2:]
                to.add(r["by"])
        id = f"{now}-{secrets.token_hex(3)}"
        m = {"k": p["k"], "s": "M#" + id, "by": self.pid, "who": self.ns + self.pid, "at": now, "text": t, "re": re_}
        ops = [("new", m), ("put", {"k": p["k"], "s": "C#" + id, "m": m["s"]}), ("upd", p["k"], "post", {"add": {"talk": 1}})]
        for who in to - {self.pid}:
            if not self.db.get(self.ns + "U#" + who, "B#" + self.pid):
                ops.append(("put", {"k": self.ns + "N#" + who, "s": id, "post": p["k"].split("P#")[1], "sym": p["sym"], "by": self.pid, "who": self.ns + self.pid, "text": t[:160], "ttl": now // 1000 + KEEP_NEWS_D * 86400}))
        self.db.write(ops)
        return {"msg": self.msgs(p["k"], [m])[0], "n": p.get("talk", 0) + 1}

    def op_unsay(self, b, force=False):
        p = self.post_of(b.get("id"))
        m = self.db.get(p["k"], "M#" + str(b.get("msg"))[:40])
        if not m or m.get("gone"):
            return {"ok": True}
        if m["by"] != self.pid and not self.owner and not force:
            raise No(403, "own", "Only its author can delete it.")
        now = int(self.now() * 1000)
        try:
            self.db.write([("upd", p["k"], m["s"], {"set": {"gone": 1, "text": None, "re": None, "who": None}, "want": {"gone": None}}), ("put", {"k": p["k"], "s": f"C#{now}-{secrets.token_hex(3)}", "m": m["s"]}), ("upd", p["k"], "post", {"add": {"talk": -1}})])
        except Conflict:
            pass
        return {"ok": True}

    def op_news(self, b):
        """What came for this person since a moment: messages under their charts and replies to them. The phone asks for notifications."""
        after = str(b.get("after") or "")
        after = after if re.match(r"^\d{13}$", after) else str(int(self.now() * 1000) - 86400000)
        rows = self.db.query(self.ns + "N#" + self.pid, "", after=after, limit=20)
        off = self.blocked()
        names = self.names({r["by"] for r in rows if r.get("by")})
        return {"list": [{"post": r["post"], "sym": r["sym"], "name": names.get(r.get("by"), ""), "text": r["text"], "at": int(r["s"][:13]), **({"report": True} if r.get("report") else {})} for r in rows if r.get("by") not in off], "at": str(int(self.now() * 1000))}

    # ---------- keeping it decent ----------
    def op_block(self, b):
        who = str(b.get("who") or "")
        if who == self.pid or not self.db.get(self.ns + "U", who):
            raise No(400, "who", "That person is not on the feed.")
        key = (self.ns + "U#" + self.pid, "B#" + who)
        self.db.write([("put", {"k": key[0], "s": key[1], "at": int(self.now())}) if b.get("on", True) else ("del", *key)])
        return {"ok": True}

    def op_blocked(self, b):
        l = self.blocked()
        return {"list": [{"id": p, "name": n} for p, n in sorted(self.names(l).items(), key=lambda x: x[1].lower())]}

    def op_report(self, b):
        p, why = self.post_of(b.get("id")), b.get("why") if b.get("why") in WHY else "other"
        m = self.db.get(p["k"], "M#" + str(b.get("msg"))[:40]) if b.get("msg") else None
        who = (m or p)["by"]
        key, now = hashlib.sha256(f"{self.pid}|{p['k']}|{(m or p)['s']}".encode()).hexdigest()[:20], int(self.now() * 1000)
        words = ((m or p).get("text") or (m or p).get("view") or "")[:400]
        try:
            self.db.write([("new", {"k": self.ns + "R", "s": key, "at": now, "by": self.pid, "who": self.ns + self.pid, "whose": who, "post": p["k"].split("P#")[1], "msg": m["s"][2:] if m else None, "why": why, "text": words}),
                           ("upd", p["k"], (m or p)["s"], {"add": {"flags": 1}})])
        except Conflict:
            return {"ok": True}
        if m and m.get("flags", 0) + 1 == HIDE_AT:           # phones that have the chat open learn that it went
            self.db.put({"k": p["k"], "s": f"C#{now}-{secrets.token_hex(3)}", "m": m["s"]})
        for o in (self.db.get(self.ns + "SET", "owners") or {}).get("l", []):
            if o != self.pid:
                self.db.put({"k": self.ns + "N#" + o, "s": f"{now}-{secrets.token_hex(3)}", "post": p["k"].split("P#")[1], "sym": p["sym"], "report": 1, "text": words[:160] or "A chart", "ttl": now // 1000 + KEEP_NEWS_D * 86400})
        return {"ok": True}

    # ---------- the feed's own charts: official and open sources only, so everybody may see them ----------
    def op_charts(self, b):
        return {"list": [{"id": "feed:" + i["s"], "name": i["name"], "group": i["group"], "src": i["src"], "last": i["last"]} for i in self.db.query("OPENLIST", limit=200)]}

    def op_chart(self, b):
        i = self.db.get("OPEN", re.sub(r"^feed:", "", str(b.get("id") or ""))[:40])
        if not i:
            raise No(404, "gone", "This chart is not on the feed's list.")
        return {"id": "feed:" + i["s"], "name": i["name"], "src": i["src"], "obs": json.loads(gzip.decompress(i["data"]))}

    # ---------- leaving ----------
    def op_erase(self, b):
        """Everything of this person goes: charts with their chats, messages, thumbs, answers, reports, blocks, name. What is
        left is a note for the nightly job, which then deletes the sign-in itself and the note."""
        u, pid = self.person(b.get("token"))
        if pid != self.pid:
            raise No(403, "other", "Sign in with this account first.")
        if self.owner:
            raise No(403, "owner", "The owner's account keeps the feed. Close joining instead.")
        end, start = self.now() + 12, None
        while True:
            got, start = self.db.of(self.ns + self.pid, start)
            for x in got:
                self.forget(x)
            if not got and not start:
                break
            if self.now() > end:
                return {"ok": True, "more": True}
        self.db.clear(self.ns + "N#" + self.pid)
        self.db.clear(self.ns + "U#" + self.pid)
        self.db.write([("del", self.ns + "NAME", self.me["name"].lower()), ("del", self.ns + "U", self.pid), ("put", {"k": self.ns + "GONE", "s": u["id"], "at": int(self.now() * 1000)})])
        self.count(-1)
        return {"ok": True}

    def forget(self, x):
        k, s = x["k"], x["s"]
        if s == "post":
            self.db.clear(k)
        elif s.startswith("M#"):
            m = self.db.get(k, s)
            if m:
                now = int(self.now() * 1000)
                ops = [("del", k, s)] if m.get("gone") else [("put", {"k": k, "s": s, "at": m["at"], "gone": 1}), ("put", {"k": k, "s": f"C#{now}-{secrets.token_hex(3)}", "m": s}), ("upd", k, "post", {"add": {"talk": -1}})]
                self.drop(ops, k, s)
        elif s.startswith("V#"):
            self.drop([("mustdel", k, s), ("upd", k, "post", {"add": {"up": -1, "rank": -RANK}})], k, s)
        elif s.startswith("A#"):
            a = self.db.get(k, s)
            if a:
                self.drop([("mustdel", k, s), ("upd", k, "post", {"add": {f"n{a['a']}": -1}})], k, s)
        else:
            self.db.write([("del", k, s)])

    def drop(self, ops, k, s):
        try:
            self.db.write(ops)
        except Conflict:                                     # its chart went at the same moment
            self.db.write([("del", k, s)])

    # ---------- the owner's desk ----------
    def only_owner(self):
        if not self.owner:
            raise No(403, "owner", "Only the owner of the feed can do this.")

    def people(self, rows):
        return [{"id": p["s"], "name": p["name"], "at": p["at"], "owner": bool(p.get("owner")), "out": bool(p.get("out"))} for p in rows]

    def op_desk(self, b):
        self.only_owner()
        if (self.db.get(self.ns + "SET", "owners") or {}).get("l") != [self.pid]:
            self.db.put({"k": self.ns + "SET", "s": "owners", "l": [self.pid]})             # who hears about reports
        rep = sorted(self.db.query(self.ns + "R", limit=200), key=lambda r: -r["at"])
        new, _ = self.db.feed(self.ns + "PEOPLE", "at", limit=100)
        n = self.names({x for r in rep for x in (r["by"], r["whose"])})
        codes = [{"code": c["s"][:4] + "-" + c["s"][4:], "ends": c["ends"], "used": c.get("used")} for c in self.db.query(self.ns + "I", limit=200) if c["ends"] > self.now() * 1000 or c.get("used")]
        return {"joining": self.settings()["joining"], "codes": sorted(codes, key=lambda c: -c["ends"]), "total": (self.db.get(self.ns + "SET", "people") or {}).get("n", 0), "people": self.people(sorted(new, key=lambda p: not p.get("owner"))),
                "reports": [{"id": r["s"], "by": n[r["by"]], "whose": n[r["whose"]], "why": r["why"], "text": r.get("text", ""), "at": r["at"]} for r in rep]}

    # ---------- the owner's own reads ----------
    def op_calendar(self, b):
        """The economic calendar as it stands this minute."""
        self.only_owner()
        try:
            return self.calendar(self.now())
        except Exception as e:                               # the app then shows the day's own document
            print("calendar not read:", type(e).__name__)
            raise No(503, "calendar", "The live calendar did not answer. Try again in a moment.") from e

    def op_release(self, b):
        """What one US release showed each time since 2014: [day, actual, expected, before]."""
        self.only_owner()
        try:
            return {"name": text(b.get("name"), 90, False), "past": (self.past() or {}).get(text(b.get("name"), 90, False), [])}
        except Exception as e:
            print("past not read:", type(e).__name__)
            raise No(503, "past", "The record did not answer. Try again in a moment.") from e

    def op_trace(self, b):
        """What went wrong on the owner's phone: screen, step and message, nothing he typed. Gone by itself after three weeks."""
        self.only_owner()
        now, rows = int(self.now()), [x for x in (b.get("rows") or [])[:20] if isinstance(x, dict)]
        rows = [{k: text(x.get(k), 400, False) for k in ("at", "kind", "where", "what")} for x in rows]
        if rows:
            self.db.put({"k": self.ns + "TRACE", "s": f"{now}-{secrets.token_hex(3)}", "app": text(b.get("app"), 60, False), "rows": rows, "ttl": now + 21 * 86400})
        return {"ok": True}

    def op_find(self, b):
        self.only_owner()
        got = self.db.query(self.ns + "NAME", text(b.get("name"), 24, False).lower() or "?", limit=20)
        return {"people": self.people(self.db.many([(self.ns + "U", x["p"]) for x in got]).values())}

    def op_joining(self, b):
        self.only_owner()
        if b.get("mode") not in ("closed", "invite", "open"):
            raise No(400, "mode", "Choose nobody, by code, or anyone.")
        self.db.put({"k": self.ns + "SET", "s": "set", "joining": b["mode"], "at": int(self.now())})
        return {"joining": b["mode"]}

    def op_invite(self, b):
        self.only_owner()
        if self.settings()["joining"] != "invite":
            raise No(400, "closed", "Open joining first.")
        code = "".join(secrets.choice("ABCDEFGHJKMNPQRSTUVWXYZ23456789") for _ in range(8))
        self.db.put({"k": self.ns + "I", "s": code, "ends": int(self.now() * 1000) + CODE_D * 86400000, "ttl": int(self.now()) + 90 * 86400}, new=True)
        return {"code": code[:4] + "-" + code[4:]}

    def op_uninvite(self, b):
        self.only_owner()
        self.db.write([("del", self.ns + "I", re.sub(r"[^A-Z0-9]", "", str(b.get("code") or "").upper()) or "-")])
        return {"ok": True}

    def op_ban(self, b):
        self.only_owner()
        who = self.db.get(self.ns + "U", str(b.get("who") or ""))
        if not who or who.get("owner"):
            raise No(400, "who", "That person can't be put out.")
        self.db.write([("upd", self.ns + "U", who["s"], {"set": {"out": True if b.get("on", True) else None}})])
        return {"ok": True}

    def op_settle(self, b):
        self.only_owner()
        r = self.db.get(self.ns + "R", str(b.get("report") or ""))
        if not r:
            return {"ok": True}
        if b.get("do") in ("remove", "ban"):
            if r.get("msg"):
                try:
                    self.op_unsay({"id": r["post"], "msg": r["msg"]}, force=True)
                except No:
                    pass
            else:
                self.db.clear(self.ns + "P#" + r["post"])
            if b["do"] == "ban" and r["whose"] != self.pid:
                self.op_ban({"who": r["whose"]})
            for o in self.db.query(self.ns + "R", limit=1000):   # the other reports about the same thing are answered too
                if o["post"] == r["post"] and (o.get("msg") == r.get("msg") or not r.get("msg")):
                    self.db.write([("del", o["k"], o["s"])])
        else:
            try:
                self.db.write([("upd", self.ns + "P#" + r["post"], "M#" + r["msg"] if r.get("msg") else "post", {"set": {"kept": 1}})])
            except Conflict:
                pass
        self.db.write([("del", r["k"], r["s"])])
        return {"ok": True}
