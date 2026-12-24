#!/usr/bin/env python3
"""study (was ops 17601) - READ-ONLY on everything but the market AI's own private folder. First gathering of the dated readings (Khalid
Dec 24 17:56 UTC): how many series by group, from when, what is missing, and which free public text-based daily indexes answer.
Prints names, dates and counts, never a licensed row or a key."""
from collections import Counter
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "scripts/market_ai"))


class R:
    log = staticmethod(lambda m: print(str(m)[:1500], flush=True))



def main():
    import series as Q
    import sources
    import store as S
    r = R()
    if True:
        t = time.time()
        ser, px, notes = sources.load(r.log)
        r.log("gathered in %.0f s" % (time.time() - t))
        r.log("by group %s" % Counter(s.group for s in ser.values()))
        for n in notes:
            r.log("note " + n)
        for k, p in px.items():
            r.log("%s %s..%s n=%d last %.2f" % (k, p[0][0], p[-1][0], len(p), p[-1][1]))
        for k, s in sorted(ser.items()):
            if not k.startswith("px:"):
                r.log("%s | %s | %s..%s n=%d last=%.4g" % (k, s.group, Q.ds(s.t[0]), Q.ds(s.t[-1]), len(s.t), s.v[-1]))
        for u in ("https://www.frbsf.org/wp-content/uploads/news_sentiment_data.xlsx", "https://www.matteoiacoviello.com/gpr_files/data_gpr_daily_recent.xls",
                  "https://www.policyuncertainty.com/media/All_Daily_Policy_Data.csv", "https://www.policyuncertainty.com/media/All_Daily_TPU_Data.csv",
                  "https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/en.wikipedia/all-access/user/Recession/daily/20150701/20261220",
                  "https://api.gdeltproject.org/api/v2/doc/doc?query=%22stock%20market%22&mode=timelinetone&format=json&startdatetime=20170101000000&enddatetime=20261220000000",
                  "http://data.gdeltproject.org/events/index.html"):
            try:
                b = S.http(u, 60, 1)
                r.log("web %s %d bytes %r" % (u[:110], len(b), b[:160]))
            except Exception as ex:  # noqa: BLE001
                r.log("web %s %s %s" % (u[:110], type(ex).__name__, str(ex)[:120]))
        for k in ("sharadar-bank/m/sep.json.gz", "sharadar-bank/m/sfp.json.gz", "sharadar-bank/m/mcap.json.gz", "sharadar-bank/m/insiders.json.gz"):
            d = S.get(k) or {}
            x = d.get("t") or {k2: v for k2, v in d.items() if isinstance(v, dict)}
            one = next(iter(x.items()), None)
            r.log("%s top %s | names %d | shape of one: %s" % (k, list(d)[:8], len(x), json.dumps({kk: "..." for kk in list(one[1])[:3]}) if one and isinstance(one[1], dict) else type(one)))


if __name__ == "__main__":
    main()
