"""ns_build - pure bookkeeping for justhodl-national-stats: plans, merging a day's answers into the bank, the status document."""
import re
import json
import os
from datetime import date, timedelta

CATS = {"prices": "Consumer prices", "ppi": "Producer and trade prices", "gdp": "GDP and national accounts", "output": "Production and activity", "jobs": "Jobs and unemployment", "pay": "Wages",
        "trade": "Trade and balance of payments", "retail": "Retail and spending", "housing": "Housing and construction", "confidence": "Confidence and surveys", "gov": "Government finances",
        "money": "Money and banks", "credit": "Credit", "rates": "Interest rates and yields", "fx": "Exchange rates", "reserves": "Reserves", "tourism": "Tourism and travel", "energy": "Energy",
        "business": "Companies and vehicles", "commodities": "Commodity prices", "commodity-indexes": "Commodity indexes"}
ORDER = list(CATS)


def plans():
    with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "ns_plans.json"), encoding="utf-8") as h:
        return json.load(h)["publishers"]


MANY = ("World", "Pacific islands", "Africa", "Latin America", "Europe")        # publishers whose series name their own country


def full_name(pub, name):
    """The country first, unless the publisher covers many or the name already says it."""
    c = pub["country"]
    n = name.strip(" ,")
    n = n[:1].upper() + n[1:]
    return n if c in MANY or c.lower() in n.lower() else "%s: %s" % (c, n)


OLD = {"D": 400, "W": 400, "M": 730, "Q": 900, "S": 1100, "A": 1500}      # days since its last date after which a series counts as ended


def alive(s, today=None):
    if re.search(r"stopped series|discontinued|série arrêtée", s.get("name") or "", re.I):
        return False
    t = today or date.today()
    return (t - date.fromisoformat(s["obs"][-1][0])).days <= OLD.get(s.get("freq"), 900)


def merge(old, got, pub, today=None):
    """Yesterday's bank + today's answers -> the new bank.  A series that did not come today stays as it was; a date the publisher
    dropped stays; a value it revised is taken."""
    have = {s["id"]: s for s in (old or {}).get("series") or []}
    fresh = 0
    now_ = today or date.today()
    far = {k: now_.isoformat() for k in "ASQM"}                           # a period that has not begun is a forecast, no reading
    week = (now_ + timedelta(days=8)).isoformat()
    for s in got:
        s = dict(s, obs=[o for o in s["obs"] if o[0] <= far.get(s.get("freq"), week)])
        if not s["obs"] or (s["id"] not in have and not alive(s, today)):
            continue
        o = {d: v for d, v in (have.get(s["id"]) or {}).get("obs") or []}
        new = {d: v for d, v in s["obs"]}
        prev = have.get(s["id"])
        if prev and prev.get("freq") == s.get("freq"):
            first = min(new)
            o = {d: v for d, v in o.items() if d < first}             # only what lies before today's answer
        else:
            o = {}
        o.update(new)
        c = s["cat"] if s["cat"] in CATS else "output"
        have[s["id"]] = {"id": s["id"], "name": full_name(pub, s["name"]), "unit": s.get("unit"), "freq": s.get("freq"), "cat": c, "cat_name": CATS[c], "obs": [[d, o[d]] for d in sorted(o)]}
        fresh += 1
    rank = {c: i for i, c in enumerate(ORDER)}
    keep = list(have.values())
    keep.sort(key=lambda s: (rank.get(s["cat"], 99), s["id"]))
    same = {}
    for s in keep:
        same.setdefault((s["name"], s["freq"], s["unit"]), []).append(s)
    for group in same.values():                                           # two series the office calls alike: its own code tells them apart
        if len(group) > 1:
            for s in group:
                s["name"] = "%s [%s]" % (s["name"][:260], s["id"].split(".", 1)[-1][:36])
    doc = {"source": pub["name"], "country": pub["country"], "link": pub["link"], "terms": pub["terms"], "series": keep}
    firsts = [s["obs"][0][0] for s in keep]
    lasts = [s["obs"][-1][0] for s in keep]
    by = {}
    for s in keep:
        by[s["cat"]] = by.get(s["cat"], 0) + 1
    return doc, {"series": len(keep), "fresh": fresh, "observations": sum(len(s["obs"]) for s in keep), "first": min(firsts) if firsts else None, "last": max(lasts) if lasts else None,
                 "since_1996": sum(1 for d in firsts if d <= "1996-12-31"), "by_category": by,
                 "places": len({s["name"].split(": ")[0] for s in keep if ": " in s["name"]}) if pub["country"] in MANY else 1}


def content(doc):
    return json.dumps((doc or {}).get("series") or [], sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def status(pl, rows, version, stamp):
    out = [rows[p["slug"]] for p in pl if p["slug"] in rows]
    ok = [r for r in out if r.get("series")]
    return {"engine": "justhodl-national-stats", "version": version, "generated_at": stamp, "what": "Official statistics read at the publishers behind TradingView's economic series, free and without a key",
            "publishers_planned": len(pl), "publishers_live": len(ok), "countries": sorted({r["country"] for r in ok if r["country"] not in MANY}),
            "series": sum(r.get("series") or 0 for r in out), "observations": sum(r.get("observations") or 0 for r in out), "publishers": out}
