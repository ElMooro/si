"""progress - the market AI's diary: what it took in each day, what it tested, what it kept or threw out, and whether it got better.

(Khalid, 2026-12-27 04:05 UTC: "my ai model should have an icon under go and it should show me its progress daily as of what did it
learn that day and up until now".)

One entry a learning day, written by the daily run and shown on ai-progress.html. A learning day runs from noon to noon in Chicago,
so the evening run after the close and any late try of the same night are one day. On a day without new market closes no new
version is taught, but his notes and the web are read and tested all the same. A day without a run stays in the diary as missed.

"Better" is measured against the copy of the AI kept from its first day (Dec 23 closes), which never learns again: both sit the
same exam on the latest year, and both predict every day, to be graded on days neither had seen.
Nothing here holds a note's words, a video's name or a licensed price: only counts, results and rules in our own words."""
from __future__ import annotations

from datetime import date, timedelta
from zoneinfo import ZoneInfo

import store as S

KEPT, DOC = S.PRIV + "progress.json", S.PUB + "progress.json"
FIRST_AS_OF, FIRST_DAY = "2026-12-23", "2026-12-24"
FROZEN = "as on the first day"
CHI = ZoneInfo("America/Chicago")
GOOD = ("held", "held_thin")
DETAIL = 120                                     # days that keep their full detail in the public file


def learn_day(now):
    return (now.astimezone(CHI) - timedelta(hours=12)).date().isoformat()


def first_version(k):
    return S.get(S.PRIV + "versions/%s/%s.json" % (k, FIRST_AS_OF), S.PRIVATE)


def fresh_readings(ser, seen):
    """readings that arrived since the last look: {group: how many}, and the newest day of each series, kept for next time."""
    n, now = {}, {}
    for sid, s in ser.items():
        if not len(s.t):
            continue
        now[sid] = int(s.t[-1])
        if s.group != "brain" and seen and sid in seen:
            c = int((s.t > seen[sid]).sum())
            if c:
                n[s.group] = n.get(s.group, 0) + c
    return n, now


def pooled(versions, k):
    """misses of all the odds together against the usual odds' misses, on the same exam: 0.10 means a tenth smaller."""
    z = [(v[k], v["usual"]) for v in versions if v.get("better") == "lower" and v.get(k) is not None and v.get("usual")]
    return round(1 - sum(a for a, _ in z) / sum(b for _, b in z), 4) if len(z) >= 3 else None


def score(versions):
    s = {"odds": pooled(versions, "now"), "odds_first": pooled(versions, "first")}
    for v in versions:
        if v.get("better") == "higher":
            s[v["id"]], s[v["id"] + "_first"] = v.get("now"), v.get("first")
    return s


def gained(v):
    """did this version really do better than the one it replaced, by more than a hair?"""
    if v.get("what") != "new" or v.get("now") is None or v.get("was") is None:
        return False
    return (v["was"] - v["now"]) > .005 * max(v["was"], 1e-9) if v["better"] == "lower" else v["now"] - v["was"] > .002


def state(e):
    """learned: something that changes a prediction or passed its test; nothing: it studied and nothing came of it."""
    if e.get("first"):
        return "first"
    if not e.get("studied"):
        return "looked" if e.get("closed") else "missed"
    n = e.get("notes") or {}
    if any(gained(v) for v in e.get("versions") or []) or e.get("switched") or any(x["now"] in GOOD for x in (n.get("found") or []) + (n.get("changed") or [])) or e.get("helps_new"):
        return "learned"
    return "nothing"


def merge(a, b):
    """two runs of one learning day become one entry: what was new adds up, everything else is the later run's."""
    if not a or a["day"] != b["day"] or not a.get("studied"):
        return dict(b, runs=((a or {}).get("runs") or []) + b["runs"]) if a and a["day"] == b["day"] else b
    o = dict(b, runs=a["runs"] + b["runs"], closed=a.get("closed") and b.get("closed"))
    if b.get("closed") and not a.get("closed"):
        o.update({k: a.get(k) for k in ("versions", "score", "as_of")})
    for part, keys in (("data", ("points", "new_series")), ("notes", ("new", "videos_new", "words_new")), ("web", ("companies_new", "points"))):
        x, y = a.get(part) or {}, dict(b.get(part) or {})
        for k in keys:
            if x.get(k) is not None or y.get(k) is not None:
                y[k] = (x.get(k) or 0) + (y.get(k) or 0)
        o[part] = y
    g = dict((a.get("data") or {}).get("groups") or {})
    for k, v in ((b.get("data") or {}).get("groups") or {}).items():
        g[k] = g.get(k, 0) + v
    o["data"]["groups"] = g
    for k in ("found", "changed"):
        o["notes"][k] = ((a.get("notes") or {}).get(k) or []) + ((b.get("notes") or {}).get(k) or [])
    for k in ("switched", "helps_new"):
        o[k] = (a.get(k) or []) + (b.get(k) or [])
    o["graded_new"] = (a.get("graded_new") or 0) + (b.get("graded_new") or 0)
    return o


def seed(book, names, companies):
    """the days before the diary began, from the version log: nothing is made up, and what was not counted stays blank."""
    vs = {}
    for x in book:
        for v in x.get("learning") or []:
            vs[v["id"]] = dict(id=v["id"], name=names.get(v["id"], v["id"]), what="first" if x["as_of"] == FIRST_AS_OF else v["what"], now=v["exam_new"] if v["what"] != "kept" else v["exam_old"],
                               tried=v["exam_new"], was=v["exam_old"], first=v["exam_old"] if x["as_of"] != FIRST_AS_OF else v["exam_new"], usual=None, better=v["better"], lessons=v.get("lessons"), since=v.get("in_use"))
    one = {"day": FIRST_DAY, "first": True, "studied": True, "closed": False, "as_of": max([x["as_of"] for x in book] or [FIRST_AS_OF]), "runs": [x["at"] for x in book], "versions": list(vs.values()),
           "data": {"readings": book[-1].get("readings") if book else None}, "notes": {"total": 13075, "new": 13075, "videos": 0, "videos_new": 0, "ideas": 109, "found": [], "changed": []}, "web": {"companies": companies}, "tested": {"recipes": 143, "ideas": 109, "ways": 7}}
    two = {"day": "2026-12-25", "studied": False, "closed": True, "as_of": "2026-12-24", "runs": ["2026-12-26T03:09:31+00:00", "2026-12-26T07:49:46+00:00", "2026-12-26T11:46:31+00:00", "2026-12-26T16:19:13+00:00"]}
    return [one, two]


def public(days, today, now, extra):
    """the page's file: every day since the first, missed ones included, newest last, with what has added up."""
    by = {d["day"]: d for d in days}
    a, out = date.fromisoformat(FIRST_DAY), []
    while a.isoformat() <= today:
        e = dict(by.get(a.isoformat()) or {"day": a.isoformat(), "studied": False, "closed": a.weekday() >= 5, "missed": True, "runs": []})
        e["state"] = "missed" if e.get("missed") else state(e)
        out.append(e)
        a += timedelta(days=1)
    for e in out[:-DETAIL]:
        e.pop("versions", None)
        for k in ("found", "changed"):
            (e.get("notes") or {}).pop(k, None)
    st = [e for e in out if e.get("studied")]
    taught = [v for e in st if not e.get("closed") for v in e.get("versions") or []]
    last = st[-1] if st else {}
    tot = {"days": len(out), "studied": len(st), "learned": sum(e["state"] in ("learned", "first") for e in out), "nothing": sum(e["state"] == "nothing" for e in out), "looked": sum(e["state"] == "looked" for e in out),
           "missed": sum(e["state"] == "missed" for e in out), "taught": len(taught), "adopted": sum(v["what"] in ("new", "first") for v in taught), "refused": sum(v["what"] == "kept" for v in taught), "gained": sum(gained(v) for v in taught),
           "points": sum((e.get("data") or {}).get("points") or 0 for e in st), "notes": (last.get("notes") or {}).get("total"), "videos": (last.get("notes") or {}).get("videos") or 0, "ideas": (last.get("notes") or {}).get("ideas"),
           "companies": (last.get("web") or {}).get("companies"), "switched": sum(len(e.get("switched") or []) for e in st), "graded": sum(e.get("graded_new") or 0 for e in st)}
    return dict(extra, updated=now.isoformat(timespec="seconds"), start=FIRST_DAY, today=today, totals=tot, days=out)


def live_against_first(live):
    """on graded days: the average miss of the odds as published, and of the first day's copy. {} until the first grades."""
    out = {}
    for i, r in (live or {}).items():
        f = r.get(FROZEN)
        if f:
            out[i] = {"first": round(f[0], 4), "days": f[1]}
    return out

