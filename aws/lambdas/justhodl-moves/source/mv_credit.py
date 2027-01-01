"""All the ICE BofA bond indexes (Khalid, 2027-01-01: "All different ice boa metrics to it"): every index's spread over Treasuries,
yield, yield to worst and total return, how each changed, and where the spread stands in its own record. A small copy of
data/bofa-heat.json for the phone: one list, and one small file of month ends per index. Pure."""
import re

DOC = "data/bofa-heat.json"
SPANS = ["d1", "w1", "m1", "m3", "m6", "ytd", "y1", "y3"]
TR = ["w1", "m1", "m3", "m6", "ytd", "y1", "y3", "y5"]
GROUP = {"core": "US and euro", "mat": "By maturity", "em": "Emerging markets", "emusd": "Emerging, in dollars"}
SHORT = {"US Corporate": "US investment grade", "US High Yield": "US junk bonds", "CCC & Lower US High Yield": "CCC and lower", "Euro High Yield": "Euro junk bonds", "EM Corporate Plus": "All emerging", "US EM Liquid Corporate Plus": "All, in dollars", "15+ Year US Corporate": "15 years and over",
         "US EM Corporate Plus": "In dollars", "Euro EM Corporate Plus": "In euros"}


# gaps the desk does not work out itself: the step from each rating to the next, long against short, and the poorer world against America
MORE = [("AA over AAA", "BAMLC0A2CAA", "BAMLC0A1CAAA"), ("Single-A over AA", "BAMLC0A3CA", "BAMLC0A2CAA"), ("BB over BBB", "BAMLH0A1HYBB", "BAMLC0A4CBBB"), ("Single-B over BB", "BAMLH0A2HYB", "BAMLH0A1HYBB"), ("CCC over single-B", "BAMLH0A3HYC", "BAMLH0A2HYB"),
        ("Over 15 years against 1 to 3 years", "BAMLC8A0C15PY", "BAMLC1A0C13Y"), ("Emerging junk over US junk", "BAMLEMHBHYCRPIOAS", "BAMLH0A0HYM2"), ("Emerging junk over emerging investment grade", "BAMLEMHBHYCRPIOAS", "BAMLEMIBHGCRPIOAS")]


def gap(a, b):
    """(how far one spread stands over another, its changes and its place among its own months), month ends"""
    if not a or not b or a["oas"].get("lvl") is None or b["oas"].get("lvl") is None:
        return None
    less = lambda x, y: None if x is None or y is None else round(x - y, 1)       # noqa: E731
    g, h, o = dict(map(tuple, a["h"])), dict(map(tuple, b["h"])), b["oas"].get("chg") or {}
    m = [[d, round(g[d] - h[d], 1)] for d in sorted(g) if g[d] is not None and h.get(d) is not None]
    if len(m) < 60:
        return None
    now, v = less(a["oas"]["lvl"], b["oas"]["lvl"]), sorted(x[1] for x in m)
    lo, hi, last = min(m, key=lambda x: x[1]), max(m, key=lambda x: x[1]), [x[1] for x in m[-60:]]
    return {"oas": [min(a["oas"]["date"], b["oas"]["date"]), now, *[less((a["oas"].get("chg") or {}).get(k), o.get(k)) for k in SPANS]], "rank": round(100 * sum(x <= now for x in v) / len(v), 1), "rank5": round(100 * sum(x <= now for x in last) / len(last), 1),
            "lo": [lo[0], min(lo[1], now)], "hi": [hi[0], max(hi[1], now)], "mid": v[len(v) // 2], "from": m[0][0][:4], "sp": [x[1] for x in m[-24:]]}, m


def name(n):
    if n in SHORT:
        return SHORT[n]
    s = re.sub(r" (US )?EM (Liquid )?Corporate Plus$| US Corporate$| US High Yield$", "", n)
    s = re.sub(r"^(\d+)-(\d+) Year$", r"\1 to \2 years", s).replace("AAA-A", "AAA to A").replace("B & Lower", "B and lower").replace("Private Sector Issuers", "Private companies").replace("Public Sector Issuers", "State companies").replace("Private Sector Financial", "Banks and insurers")
    return {"Financial": "Banks and insurers", "Non-Financial": "All but banks", "High Grade": "Investment grade", "High Yield": "Junk", "Crossover": "BBB and BB", "EMEA": "Europe, Middle East, Africa"}.get(s, s)


def reading(x):
    return [x["date"], x["lvl"], *[(x.get("chg") or {}).get(k) for k in SPANS]] if x and x.get("lvl") is not None else None


def line(l):
    """[["1996-12", 60], ...] as ["1996-12", [60, ...]], a month without a reading left empty."""
    l = [x for x in l or [] if x[1] is not None]
    if not l:
        return None
    got, (y, m), out = dict(l), map(int, l[0][0].split("-")), []
    while f"{y}-{m:02d}" <= l[-1][0]:
        out.append(got.get(f"{y}-{m:02d}"))
        y, m = (y, m + 1) if m < 12 else (y + 1, 1)
    return [l[0][0], out]


def build(doc):
    rows, each = [], {}
    for r in (doc or {}).get("rows") or []:
        o, i = reading(r.get("oas")), (r.get("ids") or {}).get("oas")
        if not o or not i:
            continue
        rec, t, h = r.get("rec") or {}, r.get("tr") or {}, r.get("hist") or {}
        rows.append({"id": i, "n": name(r["n"]), "f": r["n"], "g": GROUP.get(r.get("g"), "Other"), "oas": o, "ey": reading(r.get("ey")), "ytw": reading(r.get("ytw")), "tr": [t["date"], *[(t.get("r") or {}).get(k) for k in TR]] if t.get("date") else None, "dd": t.get("dd"),
                     "rank": rec.get("pct_all"), "rank5": rec.get("pct_5y"), "lo": rec.get("lo"), "hi": rec.get("hi"), "mid": rec.get("median"), "from": (rec.get("start") or "")[:4], "sp": [x[1] for x in (h.get("oas") or [])[-24:]], **({"late": True} if r.get("stale") else {})})
        if t.get("dd") is not None:
            rows[-1]["dd"] = t["dd"]                       # how far its return index stands under its best day
        each[i] = {"id": i, "f": r["n"], **{k: line(h.get(k)) for k in ("oas", "ey", "tr")}, "y": [[y, v.get("tr"), v.get("oas"), v.get("ey")] for y, v in sorted((r.get("years") or {}).items())]}
    if len(rows) < 40:
        return None, {}
    gaps = []
    for p in doc.get("pairs") or []:
        o, rec = reading(p.get("gap")), p.get("rec") or {}
        if o:
            k = "gap-" + p["k"].replace("_", "-")
            gaps.append({"id": k, "n": p["n"], "f": p["n"], "g": "Gaps", "oas": o, "rank": rec.get("pct_all"), "rank5": rec.get("pct_5y"), "lo": rec.get("lo"), "hi": rec.get("hi"), "mid": rec.get("median"), "from": (rec.get("start") or "")[:4], "sp": [x[1] for x in (p.get("hist") or [])[-24:]]})
            each[k] = {"id": k, "f": p["n"], "oas": line(p.get("hist"))}
    by = {x["id"]: x for x in doc["rows"] for x in [{"id": (x.get("ids") or {}).get("oas"), "oas": x.get("oas"), "h": (x.get("hist") or {}).get("oas") or []}] if x["id"] and x["oas"]}
    for n, a, b in MORE:
        got = gap(by.get(a), by.get(b))
        if got:
            k = "gap-" + "-".join(w for w in re.sub(r"[^a-z ]", "", n.lower()).split())
            gaps.append({"id": k, "n": n, "f": n, "g": "Gaps", **got[0]})
            each[k] = {"id": k, "f": n, "oas": line(got[1])}
    return {"d": max(r["oas"][0] for r in rows), "spans": SPANS, "trs": TR, "groups": [g for g in GROUP.values() if any(r["g"] == g for r in rows)], "rows": rows, "gaps": gaps, "tight": sum((r["rank"] or 50) <= 25 for r in rows), "wide": sum((r["rank"] or 50) >= 75 for r in rows)}, each
