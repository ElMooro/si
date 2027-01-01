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
        each[i] = {"id": i, "f": r["n"], **{k: line(h.get(k)) for k in ("oas", "ey", "tr")}}
    if len(rows) < 40:
        return None, {}
    gaps = []
    for p in doc.get("pairs") or []:
        o, rec = reading(p.get("gap")), p.get("rec") or {}
        if o:
            k = "gap-" + p["k"].replace("_", "-")
            gaps.append({"id": k, "n": p["n"], "f": p["n"], "g": "Gaps", "oas": o, "rank": rec.get("pct_all"), "rank5": rec.get("pct_5y"), "lo": rec.get("lo"), "hi": rec.get("hi"), "mid": rec.get("median"), "from": (rec.get("start") or "")[:4], "sp": [x[1] for x in (p.get("hist") or [])[-24:]]})
            each[k] = {"id": k, "f": p["n"], "oas": line(p.get("hist"))}
    return {"d": max(r["oas"][0] for r in rows), "spans": SPANS, "trs": TR, "groups": [g for g in GROUP.values() if any(r["g"] == g for r in rows)], "rows": rows, "gaps": gaps, "tight": sum((r["rank"] or 50) <= 25 for r in rows), "wide": sum((r["rank"] or 50) >= 75 for r in rows)}, each
