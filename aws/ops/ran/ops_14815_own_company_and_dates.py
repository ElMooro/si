"""ops 14815 - each company's own size, dates that cannot be in the future, readings of the feed that stopped in July"""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
AFTER = "2026-12-22T02:57:00+00:00"


def J(fn, key=None):
    return ("justhodl-" + fn, {}, "data/%s.json" % (key or fn))


def main():
    from _run_chain import run
    from ops_report import report
    with report("ops_14815_own_company_and_dates") as r:
        r.heading("ops 14815 - own company, dates, stopped feed")
        bad, doc = run(r, [
            [J("talent-migration"), J("structural-pre-signals"), J("unemployment"), J("political-stocks"), J("gap-metrics", "global-m2")],
            [J("tradingview")], [J("indicator-bus")]], code_after=AFTER)
        for k in ("talent-migration", "structural-pre-signals"):
            seen = {}

            def walk(o):
                if isinstance(o, dict):
                    if o.get("ticker") and "market_cap" in o:
                        seen[o["ticker"]] = (o["market_cap"], o.get("industry"))
                    for v in o.values():
                        walk(v)
                elif isinstance(o, list):
                    for v in o:
                        walk(v)
            walk(doc("data/%s.json" % k))
            r.log("%s: %d companies, %d different sizes; %s" % (k, len(seen), len({v[0] for v in seen.values()}), list(seen.items())[:6]))
        m = doc("data/unemployment.json")["us"]["measures"]
        m = m if isinstance(m, list) else list(m.values())
        r.log("natural rate: %s" % [{a: x.get(a) for a in ("period", "value", "chg_12m")} for x in m if x.get("key") == "NROU"])
        late = []

        def dates(o):
            if isinstance(o, dict):
                if str(o.get("date") or "") > "2026-12-31":
                    late.append(o)
                for v in o.values():
                    dates(v)
            elif isinstance(o, list):
                for v in o:
                    dates(v)
        dates(doc("data/political-stocks.json"))
        r.log("Congress trades dated in the future: %d" % len(late))
        g = doc("data/global-m2.json")
        r.log("world money: %s" % {k: g.get(k) for k in ("status", "as_of_month", "total_usd_bn", "yoy_impulse_pct", "legs", "notes", "by_country_yoy_pct")})
        b = doc("data/indicator-bus.json")
        r.log("indicator list: %s current, %s set aside; USUR %s; UNRATE %s; USCJC %s" % (b["n"], (b.get("aged_out") or {}).get("n"), b["indicators"].get("USUR"),
                                                                                         {k: v for k, v in (b["indicators"].get("UNRATE") or {}).items() if k in ("v", "asof")}, b["indicators"].get("USCJC")))
        if bad:
            r.fail("not finished: %s" % ", ".join(bad))
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
