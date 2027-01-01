"""The world's stock markets, country by country (Khalid, 2027-01-01: "Global stock market performance"): a small copy of the Global
Markets desk's document for the phone, with each country's 10-year yield and default insurance beside its stocks. The Global
Markets engine writes it right after its own document (23:46 UTC); justhodl-moves, which runs before it, only makes the same copy of the last desk again. Pure."""


def r2(x, n=2):
    return None if not isinstance(x, (int, float)) or x != x or abs(x) == float("inf") else round(x, n)


DOC = "data/global-markets-desk.json"
WIN = ["1D", "1W", "1M", "3M", "6M", "YTD", "1Y"]
REGION = {"na": "North America", "latam": "Latin America", "eur": "Europe", "apac": "Asia Pacific", "mea": "Middle East, Africa"}


def moved(l):
    return [[x["s"], x["n"], r2(x["r"], 1)] for x in (l or [])[:4]]


def build(doc):
    rows = []
    for c in (doc or {}).get("countries") or []:
        s, b, k = c.get("stock"), c.get("bond") or {}, c.get("cds") or {}
        if not s or not s.get("usd"):
            continue
        z = [x for x in s.get("spark") or [] if x]
        row = {"i": c["iso3"], "n": c["name"], "g": REGION.get(c.get("region"), "Other"), "s": s.get("sym"), "x": s.get("name"), "fund": s.get("basis") == "fund", "d": s.get("date"), "st": s.get("state"), "em": c.get("tier"),
               "l": [r2((s.get("loc") or s["usd"]).get(w)) for w in WIN], "u": [r2(s["usd"].get(w)) for w in WIN], "hi": r2(s.get("under_high"), 1), "sp": [round(100 * x / z[0], 1) for x in z[::2]] if len(z) > 10 else []}
        if b.get("y10") is not None and not b.get("late"):
            row["y10"], row["y10m"] = r2(b["y10"]), r2((b.get("chg") or {}).get("1M"), 0)
        if k.get("bp") is not None and not k.get("late"):
            row["cds"], row["cdsm"] = r2(k["bp"], 0), r2((k.get("chg") or {}).get("1M"), 0)
        if b.get("rating"):
            row["rate"] = b["rating"]
        w = c.get("why") or {}
        row["why"] = {a: t[:260] for a, t in ((a, (w.get(a) or {}).get("first")) for a in ("1D", "1M")) if t}
        lead = (c.get("leaders") or {}).get("lead") or {}
        row["lead"] = {a: [moved((lead.get(a) or {}).get("up")), moved((lead.get(a) or {}).get("down"))] for a in ("1D", "1M") if lead.get(a)}
        rows.append(row)
    if len(rows) < 30 or not any(r["i"] == "USA" for r in rows):
        return None
    w = doc.get("world") or {}
    return {"d": (doc.get("as_of") or {}).get("stocks"), "win": WIN, "world": [r2((w.get("usd") or {}).get(x)) for x in WIN], "rows": rows,
            "sides": [[b["name"], *[r2((b.get("usd") or {}).get(x)) for x in WIN]] for b in doc.get("benchmarks") or [] if b.get("usd")],
            "regions": [[REGION.get(g["id"], g["name"]), g["n"], *[r2(g["avg"].get(x)) for x in WIN]] for g in doc.get("regions") or []]}
