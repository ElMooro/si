#!/usr/bin/env python3
"""Tests of justhodl-community: several people on one feed, on a table in memory (and on moto's DynamoDB where it is installed)."""
import base64
import datetime as dt
import json
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "source")]
import cf_cal as K  # noqa: E402
import cf_core as C  # noqa: E402
import cf_open as O  # noqa: E402
import cf_rights as R  # noqa: E402
from cf_store import Conflict, Dynamo, Memory  # noqa: E402

PIC = base64.b64encode(b"RIFF\x00\x00\x00\x00WEBP" + b"x" * 400).decode()
FRED = {"generated_at": "2026-12-20T00:00:00+00:00", "ids": ["SP500", "VIXCLS"]}
T0 = 1798200000.0


class World:
    """Khalid (owner) and three others, with a clock the test moves."""
    def __init__(self, db):
        self.t, self.db, self.s = T0, db, {}
        self.floor = C.Floor(db, "secret-for-tests", [" Owner@Example.com "], self.verify, lambda: FRED, lambda: self.t)

    def verify(self, token):
        return {"owner": {"id": "u-0", "email": "owner@example.com", "confirmed": True, "name": "Khalid"}, "fake": {"id": "u-9", "email": "owner@example.com", "confirmed": False, "name": "Khalid"},
                **{n: {"id": "u-" + n, "email": n + "@example.com", "confirmed": True, "name": n.title()} for n in ("ana", "ben", "cy")}}.get(token)

    def join(self, who, **a):
        r = self.floor.handle({"op": "hello", "token": who, **a})
        self.s[who] = r["session"]
        return r["me"]

    def do(self, _, op, **a):
        self.t += 1
        return self.floor.handle({"op": op, **a}, self.s[_])

    def no(self, status, _, op, **a):
        try:
            r = self.do(_, op, **a)
        except C.No as e:
            assert e.status == status, (op, e.status, e.error)
            assert e.say and e.say[0].isupper()
            return e.error
        raise AssertionError(f"{op} went through: {r}")


def fake(url, data=None):
    """The four sources, made up: every address the feed's own charts are fetched from."""
    if "coinmetrics" in url:
        if "assets=xlm" in url:
            raise OSError("no answer")
        return json.dumps({"data": [{"time": f"{(dt.date(2026, 1, 1) + dt.timedelta(i)).isoformat()}T00:00:00.000000000Z", "PriceUSD": str(90000 + i)} for i in range(200)]}).encode()
    if "treasury" in url:
        y = int(url.split(".csv/")[1][:4])
        return ("\ufeffDate,\"1 Mo\",\"3 Mo\",\"2 Yr\",\"5 Yr\",\"10 Yr\",\"30 Yr\"\n" + "\n".join(f"0{m}/15/{y},,4.0,4.1,4.2,{4.3 + m / 100:.2f},4.5" for m in range(9, 0, -1))).encode()
    if "bls" in url:
        q = json.loads(data)
        return json.dumps({"status": "REQUEST_SUCCEEDED", "Results": {"series": [{"seriesID": s, "data": [{"year": str(y), "period": f"M{m:02d}", "value": "4.1" if m != 10 else "-"} for y in range(int(q["startyear"]), int(q["endyear"]) + 1) for m in range(13, 0, -1)]} for s in q["seriesid"]]}}).encode()
    return json.dumps({"refRates": [{"effectiveDate": f"2026-0{m}-{d:02d}", "percentRate": 3.6} for m in range(1, 9) for d in range(1, 28)]}).encode()


def own_charts(w):
    said = []
    r = O.refresh(w.db, fake, dt.date(2026, 12, 24), said.append)
    assert r["charts"] == 23 and r["written"] == 23 and r["no_answer"] == ["xlm"] and "OSError" in said[0], r
    assert O.refresh(w.db, fake, dt.date(2026, 12, 24), said.append)["written"] == 0       # nothing new, nothing written
    got = json.loads(__import__("gzip").decompress(w.db.get("OPEN", "us10y")["data"]))
    assert got[0] == ["1990-01-15", 4.31] and len(got) == 37 * 9 and w.db.get("OPEN", "curve")["last"] == "2026-09-15"
    assert [x for x in json.loads(__import__("gzip").decompress(w.db.get("OPEN", "jobless")["data"])) if x[0].endswith("-10-01")] == []


def join(w, who, **a):
    return w.join(who, agree=C.RULES, **a)


def refused(f, error):
    try:
        f()
    except C.No as e:
        assert e.error == error, (error, e.error)
        return e
    raise AssertionError("went through, not " + error)


def door(w):
    for who, e in (("ana", "closed"), ("fake", "closed"), ("nobody", "signin")):
        refused(lambda: join(w, who), e)
    me = w.join("owner")
    assert me["owner"] and me["alone"] and me["joining"] == "closed" and me["name"] == "Khalid"
    assert w.no(400, "owner", "invite") == "closed" and w.no(400, "owner", "joining", mode="yes") == "mode"
    assert w.do("owner", "joining", mode="invite")["joining"] == "invite"
    codes = [w.do("owner", "invite")["code"] for _ in range(3)]
    assert all(re.match(r"^[A-Z2-9]{4}-[A-Z2-9]{4}$", c) for c in codes)
    refused(lambda: join(w, "ana"), "code")
    refused(lambda: w.join("ana", invite=codes[0]), "rules")               # the rules come first
    me = join(w, "ana", invite=codes[0].lower())
    assert not me["owner"] and not me["alone"] and "joining" not in me
    refused(lambda: join(w, "ben", invite=codes[0]), "code")               # a code works once
    assert w.do("owner", "uninvite", code=codes[2]) == {"ok": True} and len(w.do("owner", "desk")["codes"]) == 2
    assert w.do("owner", "joining", mode="open")["joining"] == "open"     # anyone who signs up
    assert "confirm" == refused(lambda: join(w, "fake"), "confirm").error
    refused(lambda: w.join("ben"), "rules")
    assert join(w, "ben")["name"] == "Ben" and join(w, "cy")["name"] == "Cy"
    assert w.floor.db.get("SET", "people")["n"] == 4
    w.do("owner", "joining", mode="closed")
    assert w.join("ana")["name"] == "Ana"                                  # members stay in when it closes
    w.floor.verify = lambda t: {"id": "u-other", "email": "x@example.com", "confirmed": True, "name": "Ana"}
    refused(lambda: join(w, "x"), "closed")
    w.do("owner", "joining", mode="open")
    assert join(w, "x")["name"] == "Ana 2"                                 # nobody can take another's name
    w.do("x", "erase", token="x")
    w.floor.verify = w.verify
    for op in ("desk", "joining", "invite", "ban", "settle", "uninvite", "find"):
        assert w.no(403, "ana", op, mode="open", who="x", name="a") == "owner"
    good = w.s["ana"]
    for bad in ("", "x.y", good[:-2] + ("AA" if good[-2:] != "AA" else "BB"), C.mint("another secret", "x", now=w.t), C.mint("secret-for-tests", w.do("ana", "me")["me"]["id"], now=w.t - 99 * 86400)):
        w.s["bad"] = bad
        assert w.no(401, "bad", "me") == "session"
    assert w.no(400, "ana", "handle") == "op" and w.no(400, "ana", "__init__") == "op"


INK = [{"k": "line", "p": [{"t": 1.7e9, "p": 90000}, {"t": 1.71e9, "p": 95000}], "c": "#1fdc8c", "x": "gone"}, {"k": "text", "p": [{"t": 1.7e9, "p": 90000}], "c": "red", "t": "A" * 90}, {"k": "script", "p": []}, {"k": "line", "p": [{"t": "1", "p": 2}]}]


def post(world, who, sym=None, **a):
    """The owner shares a picture of any chart, a member one of the feed's own charts."""
    sym = ("fred:UNRATE" if who == "owner" else "feed:btc") if sym is None else sym
    return world.do(who, "post", **{"sym": sym, "name": "A chart", "view": f"{who} on {sym}", "stance": "up", "px": 4.1, "r": "1Y", **({"how": {"r": "5Y", "iv": "1w", "style": "area", "inds": ["ma", "evil"], "ink": INK}} if sym.startswith("feed:") else {"pic": PIC, "w": 1080, "h": 1100, "type": "image/webp"}), **a})["post"]


def charts(w):
    mine = post(w, "owner", "NVDA", px=100.5, lv={"entry": 100, "target": 130, "stop": "x"}, sv={"q": "Where next?", "o": ["Up", "Down"], "hours": 24})
    assert mine["pic"] == {"w": 1080, "h": 1100} and mine["px"] == 100.5 and mine["lv"] == {"entry": 100, "target": 130}
    seen = w.do("ana", "get", id=mine["id"])["post"]                       # licensed prices stay with their author, the words do not
    assert "pic" not in seen and seen["held"] and seen["px"] is None and seen["view"] == "owner on NVDA" and seen["sv"]["o"] == ["Up", "Down"]
    assert w.no(403, "ana", "pic", id=mine["id"]) == "held"
    assert w.do("owner", "pic", id=mine["id"])["data"] == PIC
    free = post(w, "owner")
    assert w.do("ben", "pic", id=free["id"]) == {"type": "image/webp", "data": PIC} and "FRED" in w.do("ben", "get", id=free["id"])["post"]["src"]
    assert w.no(403, "ben", "pic", id=post(w, "owner", also=["SPY"])["id"]) == "held"       # one licensed line in the picture holds it back
    assert w.no(403, "ben", "pic", id=post(w, "owner", "fred:SP500")["id"]) == "held"
    # a member's chart travels as a recipe: known words and numbers, no picture, and only of charts on the feed's list
    a = post(w, "ana", pic=PIC, w=1080, h=1100, type="image/webp", name="Not Bitcoin")
    assert a["name"] == "Bitcoin" and "pic" not in a and a["how"]["src"].startswith("Coin Metrics") and a["how"]["inds"] == ["ma"] and a["how"]["style"] == "area"
    assert a["how"]["ink"] == [{k: v for k, v in INK[0].items() if k != "x"}, {"k": "text", "p": INK[1]["p"], "c": "#e9bd62", "t": "A" * 40}]
    assert w.do("ben", "get", id=a["id"])["post"]["how"] == a["how"]
    for sym in ("^GSPC", "fred:UNRATE", "feed:nope", "feed:", "lib:x/y", "NASDAQ:NVDA", "TOOLONG"):
        assert w.no(400, "ana", "post", sym=sym, view="x", pic=PIC, w=1080, h=1100, type="image/webp") == "sym"
    # a member's view on a stock travels as words: no picture, no price, no name of their own making
    assert w.no(400, "ana", "post", sym="NVDA", view="x", pic=PIC, w=1080, h=1100, type="image/webp") == "pic" and w.no(400, "ana", "post", sym="NVDA", view=" ") == "empty"
    s = w.do("ana", "post", sym="brk.b", name="Buy here", view="Cheap", px=500, r="1Y", stance="up", lv={"target": 600}, how={"r": "1Y"}, sv={"q": "Up?", "o": ["Yes", "No"]})["post"]
    assert s["sym"] == s["name"] == "BRK.B" and s["px"] is None and s["r"] == "" and "how" not in s and "pic" not in s and s["lv"] == {"target": 600} and s["sv"]["n"] == [0, 0]
    w.do("ana", "remove", id=s["id"])
    l = w.do("ana", "charts")["list"]
    assert len(l) == 23 and {x["group"] for x in l} == {"Coins", "Interest rates", "US economy"} and w.do("ana", "chart", id="feed:btc")["obs"][0] == ["2026-01-01", 90000.0]
    assert w.no(404, "ana", "chart", id="feed:xlm") == "gone"
    for bad in ({"pic": "%%%"}, {"pic": base64.b64encode(b"<script>").decode()}, {"w": 5}, {"pic": None, "view": " "}, {"sym": ""}, {"sv": {"q": "x", "o": ["a", "a"]}}, {"sv": {"q": "", "o": ["a", "b"]}}):
        try:
            post(w, "owner", **bad)
            raise AssertionError(bad)
        except C.No as e:
            assert e.status == 400
    long = post(w, "ben", view="a\u0000\u202eb" + "x" * 3000)
    assert long["view"].startswith("abx") and len(long["view"]) == 1500
    assert w.no(403, "ben", "remove", id=mine["id"]) == "own"
    w.do("ben", "remove", id=long["id"])
    assert w.no(404, "ben", "get", id=long["id"]) == "gone"
    for x in w.do("owner", "feed", sort="new", n=20)["list"]:             # the owner may remove anything
        w.do("owner", "remove", id=x["id"])
    assert w.do("owner", "feed", sort="top")["list"] == []


def ranking(w):
    a, b, c = post(w, "owner"), post(w, "ana"), post(w, "ben")
    top = lambda who="cy", **k: [p["id"] for p in w.do(who, "feed", sort="top", **k)["list"]]
    assert top() == [c["id"], b["id"], a["id"]]                # no thumbs yet: the newest first
    assert w.do("ana", "up", id=a["id"], on=True) == {"up": 1, "mine": True}
    assert w.do("ana", "up", id=a["id"], on=True) == {"up": 1, "mine": True}      # a second tap counts once
    w.do("ben", "up", id=a["id"], on=True)
    w.do("cy", "up", id=b["id"], on=True)
    assert top() == [a["id"], b["id"], c["id"]] == top(span="week") == top(span="day")
    assert w.do("ben", "up", id=a["id"], on=False) == {"up": 1, "mine": False}
    assert w.do("ben", "up", id=a["id"], on=False)["up"] == 1
    w.do("owner", "up", id=c["id"], on=True)
    w.do("ana", "up", id=c["id"], on=True)
    assert top() == [c["id"], b["id"], a["id"]]                # the most on top, the least at the bottom, ties to the newer
    l = w.do("ana", "feed", sort="top")["list"]
    assert [p["up"] for p in l] == [2, 1, 1] and [p["mine"] for p in l] == [True, False, True]
    w.do("ana", "say", id=a["id"], text="hm")
    assert [p["id"] for p in w.do("cy", "feed", sort="talk")["list"]][0] == a["id"]
    assert [p["id"] for p in w.do("cy", "feed", sort="new")["list"]] == [c["id"], b["id"], a["id"]]
    for s in ("top", "new", "talk"):                           # page by page, nothing twice, nothing lost
        got, more = [], None
        for _ in range(9):
            r = w.do("cy", "feed", sort=s, n=1, **({"after": more} if more else {}))
            got += [p["id"] for p in r["list"]]
            more = r["more"]
            if not more:
                break
        assert sorted(got) == sorted([a["id"], b["id"], c["id"]]), (s, got)
    assert w.do("cy", "feed", sort="top", after="nonsense")["list"]
    w.t += 2 * 86400
    assert top(span="day") == [] and len(top(span="week")) == 3
    return a, b, c


def survey(w):
    p = post(w, "owner", sv={"q": "Buy?", "o": ["Yes", "Wait", "No"], "hours": 24})
    assert p["sv"]["n"] == [0, 0, 0] and p["sv"]["mine"] is None
    assert w.do("ana", "answer", id=p["id"], k=0) == {"n": [1, 0, 0], "mine": 0}
    assert w.do("ana", "answer", id=p["id"], k=0)["n"] == [1, 0, 0]
    assert w.do("ana", "answer", id=p["id"], k=2) == {"n": [0, 0, 1], "mine": 2}
    assert w.do("ben", "answer", id=p["id"], k=2)["n"] == [0, 0, 2]
    for k in (3, -1, True, "0", None):
        assert w.no(400, "cy", "answer", id=p["id"], k=k) == "survey"
    w.t += 90000
    assert w.no(400, "cy", "answer", id=p["id"], k=1) == "over"
    assert w.do("cy", "get", id=p["id"])["post"]["sv"]["over"] is True


def chat(w):
    p = post(w, "owner", "NVDA")
    talk = lambda who, after="": w.do(who, "talk", id=p["id"], after=after)
    first = talk("ana")
    m1 = w.do("ana", "say", id=p["id"], text="Looks strong")["msg"]
    m2 = w.do("ben", "say", id=p["id"], text="I'd wait\n\n\n\nfor a dip", re=m1["id"])
    assert m2["n"] == 2 and m2["msg"]["re"] == {"id": m1["id"], "name": "Ana", "text": "Looks strong"} and m2["msg"]["text"] == "I'd wait\n\nfor a dip"
    new = talk("owner", first["at"])
    assert [m["text"][:5] for m in new["list"]] == ["Looks", "I'd w"] and new["n"] == 2
    assert w.no(400, "ana", "say", id=p["id"], text=" \n ") == "empty"
    assert w.no(403, "ana", "unsay", id=p["id"], msg=m2["msg"]["id"]) == "own"
    w.t += 10
    at = talk("owner")["at"]
    w.do("ben", "unsay", id=p["id"], msg=m2["msg"]["id"])
    w.do("ben", "unsay", id=p["id"], msg=m2["msg"]["id"])
    gone = talk("owner", at)
    assert [(m["id"], m.get("gone"), m["text"]) for m in gone["list"]] == [(m2["msg"]["id"], True, "")] and gone["n"] == 1
    assert [m["text"] for m in talk("cy")["list"]] == ["Looks strong"]
    news = w.do("owner", "news", after=str(int((w.t - 60) * 1000)))["list"]
    assert [(n["name"], n["sym"]) for n in news] == [("Ana", "NVDA"), ("Ben", "NVDA")]
    assert [n["name"] for n in w.do("ana", "news", after=str(int((w.t - 60) * 1000)))["list"]] == ["Ben"] and not w.do("cy", "news")["list"]
    return p, m1


def decent(w):
    p, m = chat(w)
    ana = w.do("ana", "me")["me"]["id"]
    w.do("cy", "block", who=ana)
    assert w.do("cy", "blocked")["list"] == [{"id": ana, "name": "Ana"}]
    assert not w.do("cy", "talk", id=p["id"])["list"] and all(x["by"]["id"] != ana for x in w.do("cy", "feed", sort="new", n=20)["list"])
    w.do("cy", "block", who=ana, on=False)
    assert w.do("cy", "talk", id=p["id"])["list"]
    assert w.no(400, "cy", "block", who=w.do("cy", "me")["me"]["id"]) == "who"
    for _ in range(2):
        w.do("cy", "report", id=p["id"], msg=m["id"], why="abuse")
    assert [n["text"] for n in w.do("owner", "news", after=str(int((w.t - 5) * 1000)))["list"] if n.get("report")] == ["Looks strong"]       # the owner hears of a report
    bad = post(w, "ben", view="Buy my coin")
    w.do("cy", "report", id=bad["id"], why="spam")
    d = w.do("owner", "desk")
    assert [(r["by"], r["whose"], r["why"], r["text"]) for r in d["reports"]] == [("Cy", "Ben", "spam", "Buy my coin"), ("Cy", "Ana", "abuse", "Looks strong")]
    w.do("owner", "settle", report=d["reports"][1]["id"], do="remove")
    assert not w.do("cy", "talk", id=p["id"])["list"]
    w.do("owner", "settle", report=d["reports"][0]["id"], do="ban")
    assert w.no(404, "cy", "get", id=bad["id"]) == "gone" and w.no(403, "ben", "me") == "out" and not w.do("owner", "desk")["reports"]
    try:
        w.join("ben")
        raise AssertionError("a banned person came back")
    except C.No as e:
        assert e.error == "out"
    ben = next(x for x in w.do("owner", "desk")["people"] if x["out"])
    w.do("owner", "ban", who=ben["id"], on=False)
    assert w.do("ben", "me")
    assert w.no(400, "owner", "ban", who=w.do("owner", "me")["me"]["id"]) == "who"
    assert w.do("ana", "rename", name="  Ana   Maria ")["me"]["name"] == "Ana Maria"
    assert w.do("cy", "get", id=p["id"])["post"]["by"]["name"] == "Khalid"
    assert w.do("owner", "find", name="ana m")["people"][0]["name"] == "Ana Maria" and not w.do("owner", "find", name="ana ")["people"][1:]
    for n in ("khalid", "a", "me@home.com"):
        assert w.no(400, "ana", "rename", name=n) == "name"


def hidden(w):
    """Three people report it: out of sight for everybody but its author and the owner, until the owner decides."""
    people = {}
    for i in range(3):
        w.floor.verify = lambda t: {"id": "u-" + t, "email": t + "@example.com", "confirmed": True, "name": t.title()}
        people[f"r{i}"] = join(w, f"r{i}")
    w.floor.verify = w.verify
    p = post(w, "ben", view="Something bad")
    q = w.do("ben", "say", id=p["id"], text="And a bad word")["msg"]
    at = w.do("cy", "talk", id=p["id"])["at"]
    w.t += 10
    for i in range(3):
        assert w.do("cy", "get", id=p["id"])["post"]["view"]
        w.do(f"r{i}", "report", id=p["id"], msg=q["id"], why="abuse")
        w.do(f"r{i}", "report", id=p["id"], msg=q["id"], why="abuse")
    assert [(m["id"], m.get("gone"), m["text"]) for m in w.do("cy", "talk", id=p["id"], after=at)["list"]] == [(q["id"], True, "")]
    assert not w.do("cy", "talk", id=p["id"])["list"] and w.do("ben", "talk", id=p["id"])["list"]
    for i in range(3):
        w.do(f"r{i}", "report", id=p["id"], why="spam")
    seen = lambda who: [x["id"] for s in ("top", "new", "talk") for x in w.do(who, "feed", sort=s, n=20)["list"] if x["id"] == p["id"]]
    assert w.no(404, "cy", "get", id=p["id"]) == "gone" and not seen("cy") and len(seen("ben")) == 3 and len(seen("owner")) == 3
    d = [r for r in w.do("owner", "desk")["reports"] if r["why"] == "spam"]
    assert len(d) == 3
    w.do("owner", "settle", report=d[0]["id"], do="keep")
    assert len(seen("cy")) == 3
    w.do("owner", "settle", report=d[1]["id"], do="remove")
    assert not w.do("owner", "desk")["reports"] and not seen("owner")


def leaving(w):
    """Deleting an account takes everything of that person with it, and the counts follow."""
    p, a = post(w, "owner", sv={"q": "Q", "o": ["Yes", "No"]}), post(w, "ana")
    for who in ("ana", "ben"):
        w.do(who, "up", id=p["id"], on=True)
        w.do(who, "answer", id=p["id"], k=0)
    m = w.do("ana", "say", id=p["id"], text="My words")["msg"]
    w.do("ben", "say", id=p["id"], text="Answer", re=m["id"])
    w.do("ben", "report", id=a["id"], why="spam")
    w.do("ana", "report", id=p["id"], why="other")
    at = w.do("ben", "talk", id=p["id"])["at"]
    w.t += 10
    n = w.db.get("SET", "people")["n"]
    pid = w.do("ana", "me")["me"]["id"]
    assert w.no(403, "ana", "erase", token="ben") == "other" and w.no(401, "ana", "erase") == "signin" and w.no(403, "owner", "erase", token="owner") == "owner"
    assert w.do("ana", "erase", token="ana") == {"ok": True}
    assert w.no(401, "ana", "me") == "session" and w.no(404, "ben", "get", id=a["id"]) == "gone"
    x = w.do("ben", "get", id=p["id"])["post"]
    assert (x["up"], x["sv"]["n"], x["talk"]) == (1, [1, 0], 1)
    l = w.do("ben", "talk", id=p["id"], after=at)["list"]
    assert [(k["id"], k["text"], k["by"]) for k in l if k.get("gone")] == [(m["id"], "", {"id": "", "name": "Somebody"})]
    assert [k["re"]["text"] for k in w.do("ben", "talk", id=p["id"])["list"]] == ["Deleted message"]
    assert w.db.get("SET", "people")["n"] == n - 1 and w.db.get("GONE", "u-ana") and not w.db.of(pid)[0] and not w.db.get("NAME", "ana maria")
    assert not [r for r in w.do("owner", "desk")["reports"] if r["by"] == "Somebody"]
    assert join(w, "ana")["name"] == "Ana"                                  # and may come back as somebody new


def rooms(w):
    n = len(w.do("owner", "feed", sort="new", n=20)["list"])
    w.s["t1"] = C.mint("secret-for-tests", "t1", "test", w.t, 1, n="Tester One", o=1)
    p = post(w, "t1")
    assert [x["id"] for x in w.do("t1", "feed", sort="top")["list"]] == [p["id"]] and len(w.do("owner", "feed", sort="new", n=20)["list"]) == n
    assert w.no(404, "owner", "get", id=p["id"]) == "gone" and len(w.do("t1", "desk")["people"]) == 1
    w.do("t1", "joining", mode="open")                                      # a test room opens on its own, the real one stays as it is
    w.do("owner", "joining", mode="closed")
    w.floor.verify = lambda t: {"id": "u-new", "email": "new@example.com", "confirmed": True, "name": "New"}
    refused(lambda: join(w, "new"), "closed")
    refused(lambda: join(w, "new", room=C.mint("not the secret", "room", "test", w.t, 1)), "closed")
    refused(lambda: join(w, "new", room=C.mint("secret-for-tests", "t1", "test", w.t, 1)), "closed")
    me = join(w, "new", room=C.mint("secret-for-tests", "room", "test", w.t, 1))
    assert me["name"] == "New" and len(w.do("t1", "desk")["people"]) == 2 and not w.do("owner", "find", name="new")["people"]
    w.floor.verify = w.verify


def pace(w):
    for i in range(30):
        w.t -= 1
        w.do("cy", "say", id=PACE["id"], text=str(i))
    w.t -= 1
    assert w.no(429, "cy", "say", id=PACE["id"], text="one more") == "pace"


def rights():
    js = (ROOT.parents[2] / "jh-post-x-rules.js").read_text()
    block = js.split("series: {", 1)[1].split("},", 1)[0]
    ok = {k: v for k, lvl, v in re.findall(r'"([\w-]+)": \["(\w+)","([^"]*)"\]', block) if lvl == "ok"}
    assert ok == R.OK, set(ok.items()) ^ set(R.OK.items())
    now = T0
    assert R.judge("fred:UNRATE", FRED, now) == "FRED, Federal Reserve Bank of St. Louis (UNRATE)"
    assert R.judge("lib:dol/ar539", FRED, now) and R.judge("BLS:x", FRED, now)
    for s in ("NVDA", "^GSPC", "fred:SP500", "fmp:x", "lib:te/x", "", None, "BTC-USD", "xyz:1"):
        assert R.judge(s, FRED, now) is None, s
    assert R.judge("fred:UNRATE", None, now) is None and R.judge("fred:UNRATE", FRED, now + 80 * 86400) is None
    assert R.judge_all(["fred:UNRATE", "NVDA"], FRED, now) is None and R.judge_all([], FRED, now) is None


def on(name, db):
    global PACE
    w = World(db)
    for f in (own_charts, door, charts, ranking, survey, decent, hidden, leaving, rooms):
        f(w)
    w.t += 3600
    PACE = post(w, "owner")
    w.t = (w.t // 60 + 1) * 60 + 45
    pace(w)
    print("ok on", name)


def table(ddb):
    """The table as ops 17900 makes it."""
    import importlib.util
    f = next((ROOT.parents[1] / "ops").glob("**/ops_17900_*.py"), None)
    spec = json.loads(re.search(r'TABLE = json\.loads\("""(.*?)"""\)', f.read_text(), re.S).group(1)) if f else None
    assert spec, "the script that makes the table is not here"
    ddb.create_table(**spec)
    return Dynamo(spec["TableName"], ddb)


def calendar_rows(day):
    """A calendar shaped like the provider's around one day (UTC): out this morning, due today, tomorrow and next week."""
    at = lambda d, t: f"{(day + dt.timedelta(d)).isoformat()} {t}:00"
    R = lambda d, t, c, e, i, p, x, a, u="%": {"date": at(d, t), "country": c, "event": e, "impact": i, "previous": p, "estimate": x, "actual": a, "unit": u}
    return [R(-1, "13:30", "US", "Durable Goods Orders MoM (Nov)", "High", 0.1, -0.6, -1.6), R(-1, "13:30", "US", "Core PCE Price Index MoM (Nov)", "High", 0.3, 0.2, 0.2), R(-1, "13:30", "US", "PCE Price Index YoY (Nov)", "Medium", 3.9, 3.7, 3.8),
            R(0, "13:30", "US", "Initial Jobless Claims (Dec/19)", "High", 187, 190, 181, "K"), R(0, "13:30", "US", "Continuing Jobless Claims (Dec/12)", "High", 1671, 1695, 1652, None),
            R(0, "23:58", "US", "FOMC Minutes", "High", None, None, None, None), R(0, "23:50", "JP", "Industrial Production MoM (Nov)", "Medium", 1.4, 0.5, None),
            R(1, "13:30", "US", "Goods Trade Balance (Nov)", "High", -149.7, -0.16, None, "B"), R(1, "20:30", "US", "CFTC Gold Speculative net positions", "Medium", 168.6, None, None, "K"),
            R(2, "13:30", "US", "Non Farm Payrolls (Dec)", "High", -6, 60, None, "K"), R(2, "13:30", "US", "Unemployment Rate (Dec)", "High", 4, 4.1, None), R(2, "13:30", "US", "Average Hourly Earnings MoM (Dec)", "Medium", 0.2, 0.3, None), R(2, "13:30", "US", "Participation Rate (Dec)", "Medium", 61.8, None, None),
            R(5, "13:30", "US", "Inflation Rate YoY (Dec)", "High", 3.4, 3.3, None), R(5, "13:30", "US", "Core Inflation Rate MoM (Dec)", "High", 0.3, 0.3, None), R(6, "19:00", "US", "Fed Interest Rate Decision", "High", 3.75, 3.5, None), R(7, "10:00", "EA", "GDP Growth Rate QoQ (Q4)", "High", 0.2, 0.3, None),
            R(3, "10:00", "FR", "Business Confidence", "High", 1, 1, None), R(3, "10:00", "DE", "Small one", "Low", 1, 1, None), {"date": "", "country": "US", "event": "No day", "impact": "High"}]


def calendar():
    day = dt.datetime.fromtimestamp(T0, dt.timezone.utc).date()
    asked = []
    got = K.fetch("k-1", T0, lambda u: asked.append(u) or calendar_rows(day) + calendar_rows(day))
    assert len(got["rows"]) == 17 and got["at"] == int(T0 * 1000), len(got["rows"])
    assert got["rows"] == sorted(got["rows"], key=lambda r: r[0]) and {r[1] for r in got["rows"]} == {"US", "JP", "EA"}
    assert f"from={day - dt.timedelta(K.BACK)}" in asked[0] and "apikey=k-1" in asked[0]
    for empty in ([], {"Error Message": "no"}, None):
        try:
            K.fetch("k", T0, lambda u: empty)
        except ValueError:
            continue
        raise AssertionError("an empty answer is not a calendar")
    w = World(Memory())
    w.floor.calendar, w.floor.past = lambda now: got, lambda: {"Retail Sales MoM": [["2026-11-17", 0.4, 0.3, 0.1]]}
    w.join("owner")
    w.do("owner", "joining", mode="open")
    w.join("ana", agree=C.RULES)
    assert w.do("owner", "calendar")["rows"][0][1] == "US" and w.do("owner", "release", name="Retail Sales MoM")["past"][0][1] == 0.4 and w.do("owner", "release", name="None such")["past"] == []
    assert [w.no(403, "ana", op) for op in ("calendar", "release", "trace")] == ["owner"] * 3
    w.floor.calendar = lambda now: 1 / 0
    assert w.no(503, "owner", "calendar") == "calendar"
    assert w.do("owner", "trace", app="2.0.16", rows=[{"at": "today", "kind": "error", "what": "x" * 900, "typed": "never kept"}])["ok"]
    kept = w.db.query("TRACE", limit=5)
    assert len(kept) == 1 and len(kept[0]["rows"][0]["what"]) == 400 and "typed" not in kept[0]["rows"][0] and kept[0]["ttl"] > w.t


if __name__ == "__main__":
    rights()
    calendar()
    on("memory", Memory())
    try:
        import boto3
        from moto import mock_aws
    except ImportError:
        print("moto is not here: the DynamoDB run is left out")
    else:
        with mock_aws():
            on("moto", table(boto3.client("dynamodb", region_name="us-east-1")))
    assert Conflict
    print("community tests passed")
