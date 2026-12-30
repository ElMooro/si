"""ops 19503 - do hot stocks go on to do better? (Khalid, 2026-12-30 16:47 UTC: "add a section for hottest stocks"). Stock heat's price-and-volume
part (three quarters 6-month momentum, one quarter volume against its year before: the rule the page already has, set on themes up to 2010 and
not chosen here) on the 1,500 largest US companies of each month since 1998, dead ones in, next month, after trading costs. Reads the private
Sharadar bank; writes data/theme-heat/stock-record.json: aggregates only, no price, no name of a month. Fund inflows have no history before
2025 and are not in it."""
from datetime import date, datetime, timezone
from pathlib import Path
import gzip
import json
import sys

import boto3

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared", "aws/lambdas/justhodl-theme-heat/source"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
import strict_test as S  # noqa: E402
import th_moves as M  # noqa: E402

B = "justhodl-dashboard-live"
s3 = boto3.client("s3")


def get(key):
    raw = s3.get_object(Bucket=B, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


with report("ops_19503_hot_stocks_history_test") as r:
    this = date.today().isoformat()[:7]
    rule = get("data/theme-heat.json")["rule"]
    r.log("rule on the page: %s" % json.dumps({k: rule[k] for k in ("momentum", "volume_weight")}))
    prices = get("sharadar-bank/m/sep.json.gz")["t"]
    values = get("sharadar-bank/m/mcap.json.gz")["t"]
    spy = {m: v[1] for m, v in get("sharadar-bank/m/sfp.json.gz")["t"]["SPY"].items() if v and v[1] and m < this}
    r.log("tickers with prices %d, with market values %d, S&P 500 fund months %d (%s to %s)" % (len(prices), len(values), len(spy), min(spy), max(spy)))
    months = {}
    for v in values.values():
        for m in v:
            months[m] = months.get(m, 0) + 1
    r.log("companies with a value: " + ", ".join("%s %d" % (m, months.get(m, 0)) for m in ("1998-01", "2000-06", "2005-06", "2010-06", "2015-06", "2020-06", max(spy))))
    alive = max(spy)
    r.log("tickers whose prices end before %s: %d" % (alive, sum(1 for v in prices.values() if v and max(v) < alive)))
    assert rule["momentum"] == "m6"
    out = {}
    for n in (20, 100):
        rows = M.stock_months(prices, values, spy, 6, rule["volume_weight"], top_n=n)
        ms = sorted(spy)
        nxt = dict(zip(ms, ms[1:]))
        spx = [(m, p, x, spy[nxt[m]] / spy[m] - 1) for m, p, x, _ in rows]
        out[n] = {"field": S.strict_record(rows, "stocks", "free", note="against the 1,500 largest companies of each month, equal weights"),
                  "spx": S.strict_record(spx, "stocks", "free", note="against the S&P 500 with dividends")}
        yrs = {}
        for m, _, x, b in rows:
            yrs.setdefault(m[:4], []).append((1 + x, 1 + b))
        won = 0
        for y, xs in yrs.items():
            a = b = 1.0
            for i, j in xs:
                a, b = a * i, b * j
            won += a > b
        out[n]["years"] = [won, len(yrs)]
        for k in ("field", "spx"):
            r.log("hottest %d vs %s: %s | %s | early %s | late %s" % (n, k, out[n][k]["verdict"], out[n][k]["words"], json.dumps(out[n][k]["early"]), json.dumps(out[n][k]["late"])))
        r.log("hottest %d: ahead of the field in %d of %d years before costs" % (n, won, len(yrs)))
    doc = {"engine": "justhodl-theme-heat", "tested_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "rule": {"momentum": "m6", "volume_weight": rule["volume_weight"]},
           "field_n": 1500, "top_n": 20, "from": rows[0][0], "to": rows[-1][0], "months": len(rows), "hot20": out[20], "hot100": out[100],
           "not_in_it": "fund inflows (a third of heat): no history to test yet"}
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False)
    s3.put_object(Bucket=B, Key="data/theme-heat/stock-record.json", Body=body.encode(), ContentType="application/json", CacheControl="max-age=3600")
    r.ok("written: %d bytes" % len(body))
