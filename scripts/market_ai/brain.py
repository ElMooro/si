"""brain - what Khalid's notes bring to the market AI, read and tested without anyone's help.

Two streams, both only ideas to test:
  1. the 446 ideas already written as rules in the brain check (our own words, in the open), and every idea the note reader
     (ideas.py) finds in notes added since that review;
  2. how the notes like a company to look (insiders buying, little debt, strong momentum ...), counted note by note.
Each market idea is tested the brain check's way (two halves of history, moved-around calendar, looser and tighter thresholds).
An idea found in a note may have been written after the events it explains, so history alone can't prove it: his ideas join the
predictions through trial recipes, which must also be ahead on live, graded days.

Privacy: notes are read into memory, turned into rules and forgotten. No note, no part of one and no error text is printed or
written; the private file keeps rules, dates and counts."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import re
import sys
import time
import urllib.parse
import urllib.request

import numpy as np

import book  # noqa: F401  (more of the plumbing joins the brain check's list of series)
import ideas as I
import series as Q
import store as S

sys.path.insert(0, str(S.ROOT / "aws/lambdas/justhodl-brain-check/source"))
import bc_core as BC  # noqa: E402
import bc_expr as X  # noqa: E402
import bc_round2 as R2  # noqa: E402
import bc_rules2 as RL  # noqa: E402

PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
STORE = "brain-930ffa48-60a1-4b11-8726-8848d1b827f9"
REVIEWED_MS = 1790368754931                       # the newest note read by the review behind the 446 rules
KEPT = S.PRIV + "brain/ideas.json"
# their past was rewritten later (re-estimated each week, or heavily revised): no use for learning what was known then
REWRITTEN = {"nfci", "stlfsi", "gdp", "profits", "cfnai", "payems", "indpro", "retail", "tcu", "temp_help", "jolts", "quits", "loans", "hours"}
FAMILY = {"spx": "stocks", "ndx": "stocks", "efa": "stocks", "eem": "stocks", "rec12": "slump", "rec18": "slump", "unrate": "slump", "gold": "gold", "oil": "commodities", "copper": "commodities", "btc": "crypto", "tlt": "bonds",
          "dgs10": "bonds", "hy": "credit", "dollar": "dollar", "eur": "dollar"}


def ask(url, headers=None, timeout=60):
    try:
        import jh_pass
        h = dict(jh_pass.headers(url) or {})
    except Exception:  # noqa: BLE001
        h = {}
    h.update({"User-Agent": S.UA, "Accept": "application/json"}, **(headers or {}))
    with urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=timeout) as r:
        return json.loads(r.read())


def own_file(what):
    """long histories JustHodl keeps itself, for ideas the public series can't test -> [[day, value]]."""
    if what == "breadth200":
        d = S.get("data/sp500-breadth.json") or {}
        c = d["cols"] if "cols" in d else d["columns"]
        i = [c.index(k) for k in ("day", "a200", "n200")]
        return [[Q.ds(r[i[0]]) if isinstance(r[i[0]], int) else str(r[i[0]])[:10], 100.0 * r[i[1]] / r[i[2]]] for r in d["rows"] if r[i[2]]]
    if what == "fails":
        x, t = ((S.get("data/repo-lab/history.json") or {}).get("series") or {})["ft"], []
        for g in [None] + x["gap"]:
            t.append(x["d0"] if g is None else t[-1] + g)
        return [[Q.ds(d), v] for d, v in zip(t, x["v"]) if v is not None]
    if what == "cape":                                                   # Robert Shiller's own monthly file, as GitHub's open data copy
        import csv
        import io
        with urllib.request.urlopen(urllib.request.Request("https://raw.githubusercontent.com/datasets/s-and-p-500/main/data/data.csv", headers={"User-Agent": S.UA}), timeout=60) as r:
            return [[str(z["Date"])[:10], float(z["PE10"])] for z in csv.DictReader(io.StringIO(r.read().decode())) if float(z.get("PE10") or 0) > 0]
    return []


def one(item):
    key, (sid, how) = item
    try:
        prov, sym = sid.split(":", 1)
        if prov == "JH":
            return key, BC.to_monthly(own_file(sym), how) or None
        if prov == "YF":
            d = ask(PROXY + "/yf-ohlc?symbol=%s&range=max&interval=1mo&nowarehouse=1" % urllib.parse.quote(sym))
            return key, BC.to_monthly([[datetime.fromtimestamp(int(b.get("time") or 0), timezone.utc).strftime("%Y-%m-%d"), b.get("close")] for b in d.get("bars") or []], "last")
        obs = [o if isinstance(o, list) else [o.get("date"), o.get("value")] for o in ask(PROXY + "/series?id=" + urllib.parse.quote(sid)).get("obs") or []]
        return key, BC.carry(BC.to_monthly(obs, "last"), 3) if how == "quarter" else BC.to_monthly(obs, how)
    except Exception:  # noqa: BLE001
        return key, None


def monthly():
    with ThreadPoolExecutor(8) as ex:
        return {k: v for k, v in ex.map(one, R2.series_list().items()) if v}


def every_video(tok, since=0):
    """the notes of every video in his brain, a page at a time: /brain itself carries only the newest few megabytes of them. A video whose
    check ends while the pages are read moves to the last page and pulls the others one place forward, so a list that comes out short is
    read again; what comes last counts, and each video is there once."""
    got, listed = {}, 0
    for _ in range(3):
        at = 0
        while at is not None:
            for wait in (2, 8, None):
                try:
                    d = ask(PROXY + "/owner-api/brain-videos?notes=%d&since=%d&uid=%s" % (at, since, STORE), {"X-JH-Service-Token": tok}, 90)
                    break
                except Exception:  # noqa: BLE001
                    if wait is None:
                        raise
                    time.sleep(wait)
            page, listed, after = {}, int(d["videos"]), d["next"]
            for n in d["notes"]:
                page.setdefault(video_of(n), []).append(n)
            got.update(page)
            if after is not None and int(after) <= at:
                raise ValueError("the pages do not go on")
            at = None if after is None else int(after)
        if len(got) >= listed:
            break
    if len(got) < listed:
        print("videos in the list without words in the store:", listed - len(got))
    return [n for ns in got.values() for n in ns]


def raw_notes(since=0):
    """every note as the store holds it, his own first and then every video's (since: only videos saved or checked after that moment).
    -> the notes and "", or what could be read and the reason why the rest couldn't. Never printed."""
    try:
        import boto3
        tok = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/api-admin/token", WithDecryption=True)["Parameter"]["Value"]
        d = ask(PROXY + "/brain?sync=1&videos=0&uid=" + STORE, {"X-JH-Service-Token": tok}, 90)
        own = [n for n in d.get("notes") or [] if isinstance(n, dict) and not video_of(n)]
    except Exception as ex:  # noqa: BLE001
        return [], "the notes could not be read today (%s)" % type(ex).__name__
    try:
        return own + every_video(tok, since), ""
    except Exception as ex:  # noqa: BLE001 - his own notes don't wait for the videos
        return own, "his notes were read, but not all of his videos (%s)" % type(ex).__name__


def notes():
    """every note as (when it was written, its text, the video it was written out from or "")."""
    ns, why = raw_notes()
    return [(int(n.get("created") or 0), str(n.get("text") or ""), video_of(n)) for n in ns], why


def video_of(n):
    """the id of the video a note was written out from, or "": the brain page marks such a note itself; a link in a note isn't enough."""
    if str(n.get("kind") or n.get("type") or n.get("source") or "").lower() not in ("youtube", "video", "transcript"):
        return ""
    m = re.search(r"(?:v=|youtu\.be/|shorts/|live/|embed/)([\w-]{11})", str(n.get("url") or "") + " " + str(n.get("text") or "")[:600])
    return str(n.get("video") or n.get("videoId") or n.get("video_id") or (m.group(1) if m else "") or "unnamed")


def fingerprint(r):
    return "%s > %s %+d" % (r["expr"], r["target"], r["dir"])


def read_notes(kept, ns, all_videos=True):
    """new notes -> rules and leanings. kept: the private file; ns: [(when, text, video or "")]; all_videos: False when some couldn't be read."""
    k = dict({"rules": {}, "traits": {}, "until": 0, "read": 0, "with_rule": 0, "with_trait": 0, "since_review": 0, "videos": {}}, **(kept or {}))
    known = {(r["expr"].replace(" ", ""), r["target"]) for r in RL.RULES2}
    said = {}
    for when, text, *vid in ns:                                      # another person's words: only counted here. school.py and the reader take them once their numbers were checked, and they say nothing about what he likes
        if vid and vid[0]:
            z = said.setdefault(vid[0], {"words": 0, "rules": 0, "first": (k["videos"].get(vid[0]) or {}).get("first") or when})
            z["words"] += len(text.split())
    if said or all_videos:
        k["videos"] = said if all_videos else dict(k["videos"], **said)
    fresh = sorted((n for n in ns if n[0] > k["until"] and not (len(n) > 2 and n[2])), key=lambda n: n[0])
    for when, text, *_ in fresh:
        k["read"] += 1
        tr = I.stock_ideas(text)
        k["with_trait"] += bool(tr)
        for f, d in tr:
            t = k["traits"].setdefault("%s|%d" % (f, d), {"n": 0, "first": when})
            t["n"] += 1
        got = I.market_ideas(text)
        k["with_rule"] += bool(got)
        if when > REVIEWED_MS:
            k["since_review"] += 1
        for r in got:
            f = fingerprint(r)
            if (r["expr"].replace(" ", ""), r["target"]) in known:
                continue
            x = k["rules"].setdefault(f, dict(r, n=0, first=when))
            x["n"] += 1
        k["until"] = max(k["until"], when)
    return k, len(fresh)


def test(rules, data, last_month, tg=None):
    """the brain check's own test on each rule -> {fingerprint: verdict and record}."""
    tg, out = tg or R2.build_targets2(data), {}
    for r in rules:
        x = R2.evaluate2(r, data, tg, last_month)
        f = x.get("full") or {}
        out[fingerprint(r)] = {"verdict": x["verdict"], "p": x.get("p_shift"), "events": x.get("events_total"), "on": bool(x.get("on_now")) and str(x.get("on_month") or "") >= BC.add_months(last_month, -4), "gain": f.get("diff"), "last": (x.get("onsets") or [None])[-1]}
    return out


def flags(rules, data):
    """each rule as on/off by the day it was known: [(rule, [(day, 0 or 1)])]."""
    out = []
    for r in rules:
        try:
            used = X.names_in(r["expr"])
            if used & REWRITTEN or any(not data.get(u) for u in used):
                continue
            s, lag = X.evaluate(r["expr"], data).d, R2.lag_of(used)
        except Exception:  # noqa: BLE001
            continue
        pts = [(Q.ds(Q.dn(BC.add_months(m, lag))), 1.0 if v >= .5 else 0.0) for m, v in sorted(s.items())]
        if len(pts) >= 120 and .01 < np.mean([v for _, v in pts]) < .9:
            out.append((r, pts))
    return out


def readings(rules, data):
    """-> {id: Series}: his ideas as readings the AI can learn from - every rule, and how many of a family are on (for less against)."""
    fl, out, votes = flags(rules, data), {}, {}
    for i, (r, pts) in enumerate(fl):
        sid = "brain:" + (r.get("key") or fingerprint(r))[:110]
        out[sid] = Q.Series(sid, "brain", "His idea: " + str(r.get("idea") or r.get("words"))[:90], "brain notes", pts, 1)
        fam = FAMILY.get(r["target"].split("_")[0], "other")
        for d, v in pts:
            z = votes.setdefault(fam, {}).setdefault(d, [0.0, 0])
            z[0] += v * r["dir"]
            z[1] += 1
    for fam, v in votes.items():
        most = max(n for _, n in v.values())
        pts = [(d, s / n) for d, (s, n) in sorted(v.items()) if n >= max(3, .3 * most)]
        if len(pts) >= 120:
            out["brain:vote:" + fam] = Q.Series("brain:vote:" + fam, "brain", "His ideas on %s, for less against" % fam, "brain notes", pts, 1)
    return out


def leaning(traits):
    """how strongly his notes speak for each company trait: a weight between -1 and 1, from the count of notes on each side."""
    net = {}
    for k, v in (traits or {}).items():
        f, d = k.rsplit("|", 1)
        net[f] = net.get(f, 0) + int(d) * v["n"]
    big = max((abs(v) ** .5 for v in net.values()), default=1) or 1
    return {f: round((abs(v) ** .5 / big) * (1 if v > 0 else -1), 3) for f, v in net.items() if v}


def ranking(P, w):
    """companies placed by his leanings alone: the weighted average place on the traits he speaks for."""
    num, den = np.zeros(P["ok"].shape), np.zeros(P["ok"].shape)
    for f, a in w.items():
        x = P["feats"].get(f)
        if x is None:
            continue
        ok = np.isfinite(x)
        num += np.where(ok, x, 0) * a
        den += ok * abs(a)
    return np.where(den > 0.4 * sum(abs(a) for a in w.values()), num / np.maximum(den, 1e-9), np.nan)
