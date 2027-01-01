"""The repo market and the Fed for the phone app (Khalid, 2027-01-01: "add in my app is Repo market and rever repo and sofr overnight
activity i wanna pick any spikes also icon for fed lending in repo market ... the fed individual lending and total so far also fed is
buying back treasuries ... daily buying amount and total amount", "Also add swaps", "Also add Discount Window borrowing and emergency
liquidity facility loans", "And different Securities held outright metrics").

Small copies of documents that three engines keep, for a phone: no new source, nothing worked out twice. Each of those engines calls
write() right after its own document, so the morning's repo result (15:40 UTC), the afternoon's reverse repo (21:52 UTC) and the
evening's holdings (23:40 UTC) each reach the phone the same day. build() is pure. A part whose document is missing keeps its last file."""
import gzip
import json
import statistics
from datetime import date, datetime, timedelta, timezone

BUCKET, OUT = "justhodl-dashboard-live", "data/moves/"
DOCS = {"lab": "data/repo-lab.json", "labh": "data/repo-lab/history.json", "buy": "data/fed-buying.json", "buyh": "data/fed-buying/history.json", "cash": "data/fed-buying/money.json",
        "cashh": "data/fed-buying/money-history.json", "loans": "data/fed-buying/loans.json", "buyers": "data/treasury-buyers.json", "held": "data/soma-heat.json"}
SINCE, WEEKS = "1996-01-03", "1996-06-26"                          # the first Wednesday the long lines show; the first weekly release read
BANK = {"European Central Bank": "Euro area", "Bank of Japan": "Japan", "Bank of England": "Britain", "Swiss National Bank": "Switzerland", "Bank of Canada": "Canada", "Reserve Bank of Australia": "Australia", "Bank of Korea": "Korea",
        "Banco de Mexico": "Mexico", "Norges Bank": "Norway", "Sveriges Riksbank": "Sweden", "Danmarks Nationalbank": "Denmark", "Monetary Authority of Singapore": "Singapore", "Banco Central do Brasil": "Brazil", "Reserve Bank of New Zealand": "New Zealand"}
HELD = {"tot": ("WSHOSHO", "WSHOTSL", "WSHOMCB", "WSHOFADSL"), "type": ("WSHONBNL", "WSHOBL", "WSHONBIIL", "WSHOICL"), "tmat": ("TREAS15", "TREAS1590", "TREAS911Y", "TREAS1T5", "TREAS5T10", "TREAS10Y"),
        "mmat": ("H41RESPPALGASMRNWW", "H41RESPPALGASMSNWW", "MBS911Y", "MBS1T5", "MBS5T10", "MBS10Y"), "more": ("FEDD1T5", "FEDD5T10", "WUPSHO", "WUDSHO")}
HNAME = {"WSHOSHO": "Everything held outright", "WSHOTSL": "Treasuries", "WSHOMCB": "Mortgage bonds", "WSHOFADSL": "Agency debt", "WSHONBNL": "Notes and bonds", "WSHOBL": "Bills", "WSHONBIIL": "Inflation notes (TIPS)", "WSHOICL": "Inflation added to TIPS",
         "TREAS15": "Due within 15 days", "TREAS1590": "16 to 90 days", "TREAS911Y": "91 days to a year", "TREAS1T5": "1 to 5 years", "TREAS5T10": "5 to 10 years", "TREAS10Y": "Over 10 years", "H41RESPPALGASMRNWW": "Home loans", "H41RESPPALGASMSNWW": "Commercial property loans",
         "MBS911Y": "91 days to a year", "MBS1T5": "1 to 5 years", "MBS5T10": "5 to 10 years", "MBS10Y": "Over 10 years", "FEDD1T5": "Agency debt, 1 to 5 years", "FEDD5T10": "Agency debt, 5 to 10 years", "WUPSHO": "Paid above face value", "WUDSHO": "Paid below face value"}
HGROUP = (("tot", "All of it"), ("type", "Treasuries by kind"), ("tmat", "Treasuries by time left"), ("mmat", "Mortgage bonds"), ("more", "The rest"))


def r(v, n=3):
    return None if not isinstance(v, (int, float)) or v != v else round(v, n) + 0.0


def add(d, n):
    return (date.fromisoformat(d) + timedelta(days=n)).isoformat()


def unpack(x):
    """the packed line of the repo desk's history: {d0: days since 1970, gap: [...], v: [...]}"""
    t, out = x["d0"], []
    for i, v in enumerate(x["v"]):
        t += x["gap"][i - 1] if i else 0
        out.append(((date(1970, 1, 1) + timedelta(days=t)).isoformat(), v))
    return [q for q in out if q[1] is not None]


def turn(d, days):
    """what kind of day it was: the last or first working day of a year, quarter or month, or the middle of the month, when taxes and new notes are paid for"""
    i = days.index(d)
    a, z = (days[i - 1] if i else d), (days[i + 1] if i + 1 < len(days) else None)
    m = int(d[5:7])
    last = z[:7] != d[:7] if z else (date.fromisoformat(d) + timedelta(days=4)).month != m
    if last:
        return "year end" if m == 12 else "quarter end" if m in (3, 6, 9) else "month end"
    if a[:7] != d[:7] or (i > 1 and days[i - 2][:7] != d[:7]):
        return "start of the year" if m == 1 else "start of the quarter" if m in (4, 7, 10) else "start of the month"
    if 15 <= int(d[8:]) <= 18:
        return "middle of the month"
    return ""


def spikes(gap):
    """days on which the overnight rate stood far above its own last sixty: at least 0.08 points and three times its ordinary swings, or 0.15 points whatever the swings"""
    out = []
    for i in range(60, len(gap)):
        was = [v for _d, v in gap[i - 60:i]]
        mid = statistics.median(was)
        swing = 1.4826 * statistics.median(abs(v - mid) for v in was)
        if gap[i][1] - mid >= min(15, max(8, 3 * swing)):
            out.append((gap[i][0], round(gap[i][1] - mid, 1)))
    return out


def grid(last):
    out, d = [], SINCE
    while d <= add(last, 6):                                         # the running week too, before its Wednesday
        out.append(d)
        d = add(d, 7)
    return out


def weekly(rows, days, pick=max):
    """one number a week, its highest day: {Wednesday that ends the week: value}"""
    by = {}
    for d, v in rows:
        if v is not None:
            w = add(d, (2 - date.fromisoformat(d).weekday()) % 7)
            by.setdefault(w, []).append(v)
    return [r(pick(by[d]), 3) if d in by else None for d in days]


def line(name, rows, last, note, pick=max):
    v = weekly(rows, grid(last), pick)
    i = next((k for k, x in enumerate(v) if x is not None), None)
    return None if i is None else {"n": name, "from": grid(last)[i], "last": last, "v": v[i:], "note": note}


def repo(q):
    lab, h = q["lab"], q["labh"]["series"]
    gap, rate = unpack(h["gap"]), dict(unpack(h["rate"]))
    days = [d for d, _v in gap]
    sp = spikes(gap)
    named = lambda l: [[d, r(rate.get(d), 2), x, turn(d, days)] for d, x in l]  # noqa: E731
    year = [x for x in sp if x[0] > add(days[-1], -365)]
    usual = statistics.median(v for _d, v in gap[-61:-1])
    fan = {x[0]: x for x in lab["fan"]}
    last = [d for d in days if d in fan][-250:]
    small = sorted(((d, round(v - statistics.median(x[1] for x in gap[i - 60:i]), 1)) for i, (d, v) in enumerate(gap) if i >= 60 and d >= last[0]), key=lambda x: -x[1])[:8]
    counts = {}
    for d, _x in sp:
        counts[d[:4]] = counts.get(d[:4], 0) + 1
    t = {x["id"]: x for x in lab["table"]}
    want = (("tail", "Dearest loans over SOFR"), ("iorb", "SOFR over what banks earn at the Fed"), ("gcf", "Between dealers, over tri-party"), ("effr", "Fed funds against the Fed's target"), ("bill", "SOFR over the 3-month bill"),
            ("vol", "Money behind SOFR"), ("dvp", "Cleared one bond at a time"), ("tri", "Tri-party, without the Fed"), ("gcfv", "Dealer to dealer"), ("ft", "Treasuries not delivered"), ("fm", "Mortgage bonds not delivered"), ("sl", "Treasuries borrowed from the Fed"))
    lines = {"gap": line("SOFR against the Fed's target", [x for x in gap if x[0] >= SINCE], days[-1], "The highest day of each week, in points. Before April 2018 from the New York Fed's survey of dealers."),
             "sofr": line("Overnight repo rate", sorted(rate.items()), days[-1], "The last day of each week. Before April 2018 from the New York Fed's survey of dealers.", lambda l: l[-1])}
    return {"d": days[-1], "rate": r(rate[days[-1]], 2), "prev": r(rate[days[-2]], 2), "usual": r(usual, 1), "over": r(gap[-1][1] - usual, 1), "spike": bool(sp and sp[-1][0] == days[-1]), "score": lab.get("score"),
            "ladder": [[x["id"], x["name"], x["date"], x["rate"], x.get("prev"), x.get("bn")] for x in lab["ladder"]], "band": [lab["corridor"]["bottom"], lab["corridor"]["top"], lab["corridor"]["iorb"], lab["corridor"]["floor"]],
            "edge": {k: next((x.get(k) for x in lab["ladder"] if x["id"] == "SOFR"), None) for k in ("p1", "p25", "p75", "p99")},
            "fan": [[d, *fan[d][1:6]] for d in last], "low": [[d, fan[d][8] - 0.25] for d in last], "high": [[d, fan[d][8]] for d in last],
            "year": named(year), "top": named(small), "ever": named(sorted(sp, key=lambda x: -x[1])[:12]), "count": sorted(counts.items()), "since": days[60],
            "more": [[i, n, t[i]["unit"], t[i]["date"], t[i]["v"], t[i].get("prev"), t[i].get("year"), t[i].get("rank")] for i, n in want if t.get(i) and t[i].get("v") is not None]}, lines


def level(x):
    return {k: x.get(k) for k in ("d", "bn", "peak", "w1", "w4", "w13", "w52", "ago", "rank") if k in x}


def lending(q):
    c, h, l, lab = q["cash"], q["cashh"]["days"], q["loans"], q.get("lab") or {}
    R, V, S = c["repo"], c["rrp"], c["swaps"]
    n, last = len(h["d"]), h["d"][-1]
    day = [[h["d"][i], r(h["lent"][i] or 0, 2)] for i in range(n)]
    took = [[h["d"][i], r(h["rrp"][i] or 0, 2)] for i in range(n)]
    late = {x[0]: x for x in lab.get("ops") or []}                 # the afternoon's reverse repo, after the morning's document
    took = [[d, r(late[d][4], 2)] if d in late and late[d][4] is not None and not v else [d, v] for d, v in took]
    took += [[d, r(x[4], 2)] for d, x in sorted(late.items()) if d > last and x[4] is not None]
    if took[-1][1] == 0 and took[-1][0] == c["today"] and not (took[-1][0] in late and late[took[-1][0]][4] is not None):
        took.pop()                                                 # the day's reverse repo closes at 1:15 PM: not in yet is not zero
    new = late.get(took[-1][0])
    k = lambda s: {"now": s.get("open"), **level(s["total"])}      # noqa: E731
    lines = {"repo": line("The Fed's repo loans", [x for x in [[d, v] for d, v in zip(q["cashh"]["d"], q["cashh"]["repo"]) if WEEKS <= d < h["d"][0]] + [[h["d"][i], h["repo"][i]] for i in range(n)]], last, "The highest day of each week, every loan still out. Before July 2000 Wednesdays only."),
             "rrp": line("Cash parked at the Fed", [x for x in [[d, v] for d, v in zip(q["cashh"]["d"], q["cashh"]["rrp_o"]) if WEEKS <= d < h["d"][0]] + took], took[-1][0], "The highest day of each week, without foreign central banks. Before July 2000 Wednesdays only."),
             "swaps": line("Dollars lent to central banks", [[h["d"][i], h["sw"][i]] for i in range(n) if h["d"][i] >= "2007-12-05"], last, "The highest day of each week since these lines began in December 2007. Before that they were used once, in September 2001."),
             "window": line("Discount window", list(zip(l["history"]["d"], l["history"]["window"])), l["as_of"], "One reading a week: Wednesdays, and weekly averages before December 2002."),
             "rescue": line("Emergency programs", list(zip(l["history"]["d"], l["history"]["rescue"])), l["as_of"], "Wednesdays. Every emergency program since 2007 together.")}
    for p in l["programmes"]:
        b = l["history"]["by"].get(p["id"])
        if b:
            off = len(l["history"]["d"]) - len(b)
            rows = [(l["history"]["d"][off + i], v) for i, v in enumerate(b)]
            a, z = add(p["first"], -28), add(p["last"], 28)
            use = [x for x in rows if a <= x[0] <= z]
            lines["p-" + p["id"]] = {"n": p["n"], "from": use[0][0], "v": [r(x[1], 2) for x in use], "note": "Wednesdays, as the Fed's weekly release gives them."}
    made, sides = {}, {}                                            # lent each year, every loan counted once
    for d, v in day:
        made[d[:4]] = r(made.get(d[:4], 0) + v, 1)
    for x, y in (("ECB", "Euro area"), ("BOJ", "Japan"), ("BOE", "Britain"), ("SNB", "Switzerland"), ("OTH", "All others")):
        v = (q["cashh"].get("by") or {}).get(x)
        if v:
            sides[y] = r(max([w for w in v if w is not None] or [0]), 1)
    out = {"today": c["today"], "d": {"repo": R["day"]["d"], "rrp": took[-1][0], "swaps": S["total"]["d"], "window": l["as_of"]},
           "repo": {**k(R), "day": R["day"], "days": day[-260:], "recent": R.get("recent") or [], "lent": [x for x in R.get("lent") or [] if x[3]], "years": [[y["y"], *y["repo"], made.get(y["y"])] for y in c["years"] if y["repo"]], "sum": R["sum"], "foreign": level(R["foreign"])},
           "rrp": {"last": took[-1], "n": new[5] if new and len(new) > 5 else V["day"].get("n"), "rate": V["day"].get("rate"), "days": took[-260:], "others": level(V["others"]), "foreign": level(V["foreign"]), "years": [[y["y"], *y["rrp_o"]] for y in c["years"] if y["rrp_o"]]},
           "swaps": {**k(S), "out": S["now"], "recent": S.get("recent") or [], "lent": [x for x in S.get("lent") or [] if x[3]], "banks": [{**b, "c": BANK.get(b["n"], b["n"])} for b in S["banks"]], "years": [[y["y"], *y["swaps"]] for y in c["years"] if y["swaps"]], "sides": sides},
           "window": {x: l["window"][x] for x in l["window"]}, "rescue": l["rescue"], "programmes": l["programmes"],
           "crises": [{"n": e["n"], "from": e["from"], "to": e["to"], "t": e["t"], "spx": e["spx_low"], **{x: e.get(x) for x in ("repo", "swaps", "rrp_o")}} for e in c["episodes"]][::-1]}
    return out, lines


def buying(q):
    b, h, t = q["buy"], q["buyh"], q.get("buyers") or {}
    m = h["months"]
    bought = [r(sum(m["buy"][k][i] for k in m["buy"]), 2) for i in range(len(m["m"]))]
    sold = [r(x, 2) for x in m["sell"]]
    p = b.get("plan") or {}
    own = b["owns"]
    roll = {}
    for a in t.get("recent_auctions") or []:
        if a.get("fed_addon_bn"):
            roll.setdefault(a["auction_date"], []).append([a["term"] + (" TIPS" if a["class"] == "TIPS" else ""), a["fed_addon_bn"]])
    full = sorted(roll)[1:] if len(t.get("recent_auctions") or []) >= 20 else sorted(roll)                # the oldest day of a cut list may be half a day
    return {"today": b["today"], "last": b["last_day"], "days": h["days"][-90:], "recent": [x for x in b["recent"] if not x["test"]][:40], "totals": b["totals"],
            "plan": {k: p.get(k) for k in ("from", "to", "total", "done", "left", "amounts", "over")} | {"rows": [[x["d"], x["max"], x["st"], x["sector"]] for x in p.get("rows") or []]}, "purposes": b.get("purposes"),
            "owns": {"d": own["d"], "kinds": [[x["id"], x["n"], x["bn"], x["w1"], x["w52"]] for x in own["kinds"]], "peak": own["peak"], "share": own["share"]}, "years": [[y["y"], y["bought"], y["sold"], y["rolled"], y["due"], y["chg"], y["end"], y["part"]] for y in b["years"]],
            "due": {"weeks": (b.get("due") or {}).get("weeks", [])[:8], "d30": (b.get("due") or {}).get("d30"), "d365": (b.get("due") or {}).get("d365")},
            "rolled": [[d, r(sum(x[1] for x in roll[d]), 2), roll[d]] for d in reversed(full)], "weeks": [[w["week"], w["bought_in_operations_bn"], w["auction_addons_bn"], w["change_bn"]] for w in (t.get("fed_weekly") or [])[:26]],
            "rolled_months": [[x["m"], x["auction_addons"]] for x in t.get("history") or []],
            "months": [[m["m"][i], bought[i], sold[i]] for i in range(len(bought))], "programmes": [[x["n"], x["from"], x["to"], x["bought"], x["sold"]] for x in b.get("programmes") or []][::-1]}


def monthly(h):
    got, (y, m), out = dict(map(tuple, h)), map(int, h[0][0].split("-")), []
    while f"{y}-{m:02d}" <= h[-1][0]:
        out.append(got.get(f"{y}-{m:02d}"))
        y, m = (y, m + 1) if m < 12 else (y + 1, 1)
    return [h[0][0], out]


def held(q):
    d = q["held"]
    by = {x["id"]: x for x in d["rows"]}
    rows, each = [], {}
    weeks = next((x["wk_dates"] for x in d["rows"] if x.get("wk_dates")), [])
    for g, _n in HGROUP:
        for i in HELD[g]:
            x = by.get(i)
            if not x or not isinstance(x.get("lvl"), (int, float)) or x.get("stale"):
                continue
            c, hist = x.get("d") or {}, [z for z in x.get("hist") or [] if z[0] >= "1996-01" and z[1] is not None]
            rows.append({"id": i, "n": HNAME[i], "g": g, "d": x["date"], "v": r(x["lvl"], 2), "share": r(x.get("share"), 1), "c": [r(c.get(k), 2) for k in ("w1", "w4", "w13", "ytd", "w52", "w260")], "p": r((x.get("p") or {}).get("w52"), 1), "hi": [r(x["hi"]["lvl"], 1), x["hi"]["date"]] if x.get("hi") else None,
                         "state": x.get("state"), "sp": [z[1] for z in hist[-24:]]})
            if len(hist) > 12:
                each[i] = {"id": i, "n": HNAME[i], "h": monthly(hist), "wk": [[a, b] for a, b in zip(x.get("wk_dates") or weeks, x.get("wk") or []) if b is not None], "y": [[y, v[0], v[2]] for y, v in sorted((x.get("years") or {}).items()) if y >= "1996"]}
    if len(rows) < 12:
        return None, {}
    return {"d": d["as_of"], "spans": ["w1", "w4", "w13", "ytd", "w52", "w260"], "groups": [[g, n] for g, n in HGROUP if any(x["g"] == g for x in rows)], "rows": rows,
            "parts": [[HNAME[p["id"]], by[p["id"]]["lvl"]] for p in d["parts"] if by.get(p["id"]) and isinstance(by[p["id"]].get("lvl"), (int, float))], "state": d.get("state"), "waves": [[e["state"], e["start"], e["end"], e["chg_bn"]] for e in d.get("episodes") or [] if e["end"] >= "2008"][::-1]}, each


def build(q, log=print):
    """{file under data/moves/: document}"""
    out = {}

    def put(name, f):
        try:
            got = f()
        except Exception as e:  # noqa: BLE001 - the other parts do not wait for this one
            log("phone %s: %s %s" % (name, type(e).__name__, str(e)[:120]))
            return
        doc, more = got if isinstance(got, tuple) else (got, {})
        if doc:
            out[name] = doc
            for k, v in more.items():
                if v:
                    out[("held/" if name == "held" else "fed/") + k] = v
    put("fedrepo", lambda: repo(q))
    put("fedlend", lambda: lending(q))
    put("fedbuy", lambda: buying(q))
    put("held", lambda: held(q))
    return out


def read(s3, bucket, key):
    try:
        b = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    except Exception:  # noqa: BLE001 - that part keeps its last file
        return None


def write(s3, bucket=BUCKET, engine="", version="", log=print):
    got = build({k: read(s3, bucket, v) for k, v in DOCS.items()}, log)
    head = {"engine": engine, "version": version, "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
    for name, d in got.items():
        s3.put_object(Bucket=bucket, Key=OUT + name + ".json", Body=json.dumps({**head, **d}, separators=(",", ":"), allow_nan=False).encode(), ContentType="application/json", CacheControl="max-age=300")
    return len(got)
