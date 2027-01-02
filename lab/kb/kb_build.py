"""The day's document: every name that stands somewhere in the setup, by stage (pure)."""
import datetime as dt
import math

import numpy as np

import kb_cond as Q
import kb_core as K
import kb_double as W2

FLOOR = 25e3                                    # dollars traded a day, a three-month average: under it a name can hardly be bought at all
COLS = ["t", "n", "k", "se", "ind", "lead", "st", "w", "cap", "px", "top", "far", "yrs", "b0", "b1", "ratio", "bw", "tight", "bo", "force", "vol", "first", "held", "nheld", "fail", "run",
        "sales", "profit", "firm", "fast", "nf", "now", "mon", "monr", "fund", "adv", "open", "by", "why", "spx", "sector", "own", "dxy", "sf", "signs", "of", "dbw", "dbm"]
WHY = {"vol": "This market has no volume figure, so the breakout is judged on its move alone", "sales": "No sales two years back in its filings, or not a company",
       "firm": "It wasn't trading in the market's last big falls", "mon": "No share count for its industry's funds", "cap": "Not a company, or no market value on file",
       "fund": "No fund for its industry with its own share count"}


def r(x, n=2):
    return None if x is None or not math.isfinite(float(x)) else round(float(x), n) + 0.0


def sig(x):
    """a price as people write it: four figures"""
    x = float(x)
    return None if not math.isfinite(x) or x <= 0 else round(x, max(0, 3 - int(math.floor(math.log10(x)))) if x < 1000 else 0)


def line(D, a, k0, t, top):
    """the little chart: month-end closes and highs as a percent of the range's top, and volume against the largest month shown"""
    c = D["c"][a, k0:t + 1]
    v = D["v"][a, k0:t + 1]
    m = np.nanmax(v) if np.isfinite(v).any() else 0
    return {"m": D["months"][k0], "c": [None if not np.isfinite(x) else int(round(100 * float(x) / top)) if x / top < 10 else int(round(10 * float(x) / top)) * 10 for x in c],
            "v": [0 if not np.isfinite(x) else int(round(99 * float(x) / m)) for x in v] if m else None}


def doubles(rows, D, weeks):
    """the double bottom of each listed name, on its weekly closes ({name: [(day, close)]}, blank where there are none) and on its month ends"""
    import calendar
    at = {str(t): i for i, t in enumerate(D["names"])}
    end = ["%s-%02d" % (m, calendar.monthrange(int(m[:4]), int(m[5:]))[1]) for m in D["months"]]
    for x in rows:
        c = D["c"][at[x["t"]]]
        x["dbm"] = W2.now([(end[j], sig(c[j])) for j in np.nonzero(np.isfinite(c))[0]])
        x["dbw"] = W2.now(weeks[x["t"]]) if weeks.get(x["t"]) else None
        x["dbk"] = True
    return rows


def scan(D, known, floor=FLOOR):
    """-> (rows, charts) of one dense bank. known(name) = {n, k, se, ind, ok} or None when the name doesn't belong here"""
    K.prep(D)
    B, pin, t = K.bases(D), K.pinned(D), len(D["months"]) - 1
    info = {a: known(n) for a, n in enumerate(D["names"])}
    ok = np.array([bool(info[a]) for a in range(len(D["names"]))])
    last = {}
    for e in K.breakouts(D, B, ok=ok):
        last[e["a"]] = e
    rows, charts = [], {}
    running = float(D["n"][:, t][np.isfinite(D["n"][:, t])].max()) if np.isfinite(D["n"][:, t]).any() else 0
    for a in np.nonzero(ok & np.isfinite(D["c"][:, t]))[0]:
        a = int(a)
        has = bool(D["has_v"][a])
        if pin[a, t] or (has and (not D["adv"][a, t] >= floor or D["trd"][a, t] < .5)):
            continue
        e = last.get(a)
        if e:
            e["first"], e["held"], e["fail"] = K.after(D, e)
        s = K.stage(D, B, e, a)
        if not s:
            continue
        name, M = D["names"][a], D["months"]
        if s[0] == "base":
            n, top, bot = int(B[0][a, t]), float(B[1][a, t]), float(B[2][a, t])
            b0, b1, e = t - n + 1, t, None
            bw, tight = D["bbw"][a, t], D["bbp"][a, t]
        else:
            n, top, bot = e["L"], e["P"], e["B"]
            b0, b1, bw, tight = e["k"] - n, e["k"] - 1, e["width"], e["tight"]
        row = dict(info[a], t=str(name), st=s[0], w=s[1], px=sig(D["c"][a, t]), top=sig(top), far=r(100 * (float(D["c"][a, t]) / top - 1), 1), yrs=r(n / 12, 1), b0=M[b0], b1=M[b1], ratio=r(top / bot, 2),
                   bw=r(100 * bw, 0), tight=r(100 * tight, 0), adv=int(D["adv"][a, t]) if has and np.isfinite(D["adv"][a, t]) else None)
        if e:
            row.update(bo=M[e["b"]], force=r(e["force"], 1), vol=r(e["vol"], 1), first=M[e["first"]] if e["first"] else None, held=M[e["held"][-1]] if e["held"] else None, nheld=len(e["held"]),
                       fail=M[e["fail"]] if e["fail"] is not None else None, run=e["b"] == t)
        row.pop("ok", None)
        rows.append(row)
        k0 = max(0, int(np.nonzero(np.isfinite(D["c"][a]))[0][0]), b0 - 12)
        charts[str(name)] = dict(line(D, a, k0, t, top), b0=b0 - k0, b1=b1 - k0, lo=int(round(100 * bot / top)), bo=e["b"] - k0 if e else None)
    return rows, charts, running


def sales(q, today):
    """{quarters, years} as first reported -> (sales of the last four quarters on the four before, net income of the last four): only what was filed"""
    def d(x):
        return dt.date.fromisoformat(x)
    Qs = {k: v for k, v in (q.get("quarters") or {}).items() if (v.get("datekey") or "9") <= today}
    ks = sorted(Qs)
    if len(ks) >= 8 and (d(today) - d(ks[-1])).days < 200 and 600 < (d(ks[-1]) - d(ks[-8])).days < 680:
        new, old, net = ([Qs[k].get(f) for k in s] for f, s in (("revenue", ks[-4:]), ("revenue", ks[-8:-4]), ("netinc", ks[-4:])))
        if None not in new and None not in old and sum(old) > 0:
            return 100 * (sum(new) / sum(old) - 1), None if None in net else sum(net)
    Ys = {k: v for k, v in (q.get("years") or {}).items() if (v.get("datekey") or "9") <= today}
    ks = sorted(Ys)
    if len(ks) >= 2 and (d(today) - d(ks[-1])).days < 500 and 330 < (d(ks[-1]) - d(ks[-2])).days < 400 and Ys[ks[-1]].get("revenue") is not None and (Ys[ks[-2]].get("revenue") or 0) > 0:
        return 100 * (Ys[ks[-1]]["revenue"] / Ys[ks[-2]]["revenue"] - 1), Ys[ks[-1]].get("netinc")
    return None, None


def signs(x):
    """his own extras, one each: (how many say yes, of how many that can be told)"""
    v = [None if x.get("yrs") is None else x["yrs"] >= 5, None if x.get("vol") is None else x["vol"] >= 3, None if x.get("firm") is None else x["firm"] <= Q.FIRM, None if x.get("fast") is None else x["fast"] > .5,
         None if x.get("monr") is None else x["monr"] >= 80, None if x.get("sales") is None else x["sales"] >= 10,
         None if not x.get("dbk") else any(q and q["s"] == "done" for q in (x.get("dbw"), x.get("dbm")))]
    return sum(1 for q in v if q), sum(1 for q in v if q is not None)


ORDER = {s: i for i, s in enumerate(("held", "testing", "breakout", "base", "off", "failed"))}


def order(rows):
    """by stage, then the leaders of their industries, then by how many of his extras say yes"""
    return sorted(rows, key=lambda x: (ORDER[x["st"]], 0 if x.get("lead") else 1, -(x["signs"] - .5 * x["of"]) if x.get("of") else 0, -(x.get("yrs") or 0), x["t"]))


def table(rows):
    return {"cols": COLS, "rows": [[x.get(c) for c in COLS] for x in rows]}
