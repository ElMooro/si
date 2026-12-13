#!/usr/bin/env python3
"""ops 7680 - READ-ONLY probe: Coin Metrics community API (free, non-commercial licence) for a Coin Metrics provider page.

Khalid, 2026-12-12: every provider's data under its own provider. The platform keeps no raw Coin Metrics store; this probe
measures the free community catalogue (assets x metrics x frequency) and one history, to size a bank.
"""
from pathlib import Path
import json
import sys
import time
import urllib.request
import urllib.error

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7680_coinmetrics_probe"
API = "https://community-api.coinmetrics.io/v4/"
UA = "JustHodl research"


def get(path):
    req = urllib.request.Request(API + path, headers={"User-Agent": UA, "Accept": "application/json"})
    t = time.time()
    try:
        with urllib.request.urlopen(req, timeout=90) as r:
            b = r.read()
            return r.status, b, time.time() - t, dict(r.headers)
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:600], time.time() - t, dict(e.headers or {})
    except Exception as e:  # noqa: BLE001
        return None, str(e).encode(), time.time() - t, {}


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7680 - Coin Metrics community probe")
        for path in ("catalog-v2/asset-metrics?page_size=10000", "catalog/asset-metrics", "reference-data/asset-metrics?page_size=10000",
                     "catalog-v2/exchange-metrics?page_size=10000", "catalog-v2/market-metrics?page_size=100", "catalog-v2/index-candles?page_size=100"):
            st, b, sec, h = get(path)
            r.section(path)
            r.log("status %s, %d bytes, %.1f s, rate headers %s" % (st, len(b), sec, {k: v for k, v in h.items() if "limit" in k.lower()}))
            try:
                j = json.loads(b)
            except Exception:  # noqa: BLE001
                r.log("body: %s" % b[:300])
                continue
            data = j.get("data") or []
            r.log("rows %d, next_page %s" % (len(data), bool(j.get("next_page_url"))))
            if data:
                r.log("first row: %s" % json.dumps(data[0])[:900])
            if path.startswith("catalog-v2/asset-metrics") and data:
                assets = len(data)
                pairs, daily = 0, 0
                mets = set()
                for a in data:
                    for m in a.get("metrics") or []:
                        mets.add(m.get("metric"))
                        for f in m.get("frequencies") or []:
                            pairs += 1
                            if f.get("frequency") == "1d":
                                daily += 1
                r.log("assets %d, distinct metrics %d, asset-metric-frequency %d, daily %d" % (assets, len(mets), pairs, daily))
                btc = next((a for a in data if a.get("asset") == "btc"), {})
                r.log("btc metrics: %d, sample %s" % (len(btc.get("metrics") or []), [m.get("metric") for m in (btc.get("metrics") or [])][:40]))
        r.section("history sample")
        st, b, sec, h = get("timeseries/asset-metrics?assets=btc&metrics=PriceUSD,CapMrktCurUSD,AdrActCnt,HashRate&frequency=1d&page_size=10000&start_time=2009-01-01")
        r.log("status %s %d bytes %.1f s" % (st, len(b), sec))
        try:
            j = json.loads(b)
            d = j.get("data") or []
            r.log("rows %d first %s last %s next %s" % (len(d), d[0] if d else None, d[-1] if d else None, bool(j.get("next_page_url"))))
        except Exception:  # noqa: BLE001
            r.log("body %s" % b[:300])
        st, b, sec, h = get("timeseries/asset-metrics?assets=btc,eth,sol&metrics=PriceUSD&frequency=1d&page_size=10000&start_time=2024-01-01")
        r.log("three assets: status %s %d bytes %.1f s" % (st, len(b), sec))
        r.kv(done=1)
    return 0


if __name__ == "__main__":
    sys.exit(main())
