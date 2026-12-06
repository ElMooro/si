#!/usr/bin/env python3
"""ops 7277 - READ ONLY, re-runnable: the price engine's rows that take their value through Massive (Polygon).

justhodl-tradingview resolves each symbol of the watchlist registry through a chain of sources; for a bare symbol the
last rung is Polygon's previous close (after FRED and Yahoo). The day Massive ends those rows become "no free source".
FMP is already one of the engine's own evidence providers (quote + profile). This op measures what an FMP rung
would give for exactly those rows:

  1. how many rows the document holds, how each is resolved (counts by source kind), how many through Polygon
  2. the Polygon rows by category, cadence and shape of symbol - COUNTS ONLY, no symbol is printed (the registry is
     read from private notes)
  3. FMP's batch quote for those symbols: how many it answers, and how far its previous close is from the row's value
Nothing is written. No function is invoked. FMP is asked at most six times (batches of 40); its key is never logged.
Massive is not asked.
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import re
import sys
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7277_price_engine_polygon_rows_probe"
BUCKET, DOC = "justhodl-dashboard-live", "data/tradingview.json"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b[A-Za-z0-9_\-]{40,}\b"), "<long token>")]


def clean(text):
    text = str(text)
    for rx, to in _MASK:
        text = rx.sub(to, text)
    return text.replace("\n", " ")


def shape(sym):
    s = str(sym)
    if re.fullmatch(r"[A-Z]{1,5}", s):
        return "1-5 letters"
    if re.fullmatch(r"[A-Z]{6,}", s):
        return "6+ letters"
    if re.fullmatch(r"[A-Z0-9]+", s):
        return "letters and digits"
    return "other"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        say = lambda t: r.log(clean(t)[:1500])      # noqa: E731
        r.heading("ops 7277 - the price engine's rows through Massive (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))
        got = s3.get_object(Bucket=BUCKET, Key=DOC)
        doc = json.loads(got["Body"].read())
        rows = None
        for k, v in (doc.items() if isinstance(doc, dict) else []):
            if isinstance(v, list) and v and isinstance(v[0], dict) and "symbol" in v[0] and len(v) > 500:
                rows, where = v, k
                break
            if isinstance(v, dict) and len(v) > 500 and all(isinstance(x, dict) for x in list(v.values())[:20]):
                rows, where = [dict(x, symbol=x.get("symbol") or s) for s, x in v.items()], k + "{}"
                break
        if rows is None:
            r.fail("the document's table of rows was not found; top-level fields: %s" % sorted(doc)[:30])
            return 1
        say("%s written %s UTC: %d rows under %s; top-level fields %s" % (DOC, got["LastModified"].strftime("%m-%d %H:%M"), len(rows), where, sorted(doc)[:24]))
        kinds, status = {}, {}
        for x in rows:
            via = str(x.get("resolved_via") or x.get("source") or "none").split(":")[0]
            kinds[via] = kinds.get(via, 0) + 1
            status[str(x.get("status"))] = status.get(str(x.get("status")), 0) + 1
        say("how the rows are resolved: %s" % dict(sorted(kinds.items(), key=lambda kv: -kv[1])[:24]))
        say("their status: %s" % dict(sorted(status.items(), key=lambda kv: -kv[1])[:10]))
        poly = [x for x in rows if str(x.get("resolved_via") or "").startswith("poly:") or str(x.get("source") or "").startswith("polygon:")]
        r.section("the rows through Polygon: %d" % len(poly))
        if not poly:
            r.ok("no row takes its value through Polygon")
            return 0
        for field in ("category", "cadence", "origin", "status", "unit"):
            c = {}
            for x in poly:
                c[str(x.get(field))] = c.get(str(x.get(field)), 0) + 1
            say("   by %s: %s" % (field, dict(sorted(c.items(), key=lambda kv: -kv[1])[:10])))
        c = {}
        for x in poly:
            c[shape(x.get("symbol"))] = c.get(shape(x.get("symbol")), 0) + 1
        say("   by the shape of the symbol: %s; with an alias of its own (resolved symbol differs): %d" % (
            c, sum(1 for x in poly if str(x.get("resolved_via") or "").split(":", 1)[-1] != str(x.get("symbol")))))
        ex = {}
        for x in poly:
            for e in (x.get("exchanges") or [])[:3]:
                ex[str(e)] = ex.get(str(e), 0) + 1
        say("   the exchanges their watchlist tags name: %s" % dict(sorted(ex.items(), key=lambda kv: -kv[1])[:14]))
        say("   fields of a row: %s" % sorted(k for k in poly[0])[:40])

        r.section("FMP's quote for the same symbols")
        key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"]
        want = {}
        for x in poly:
            target = str(x.get("resolved_via") or "").split(":", 1)[-1] or str(x.get("symbol"))
            if re.fullmatch(r"[A-Z0-9.\-]{1,12}", target):
                want[target] = x
        targets = sorted(want)[:240]
        answered, near, far, asked = {}, 0, 0, 0
        for i in range(0, len(targets), 40):
            chunk = targets[i:i + 40]
            asked += 1
            try:
                url = "https://financialmodelingprep.com/stable/batch-quote?symbols=%s&apikey=%s" % (urllib.parse.quote(",".join(chunk), safe=","), key)
                with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "JustHodl-ops/1.0"}), timeout=40) as resp:
                    back = json.loads(resp.read())
            except Exception as e:  # noqa: BLE001
                say("   a batch of %d could not be read (%s)" % (len(chunk), type(e).__name__))
                continue
            for q in back if isinstance(back, list) else []:
                if isinstance(q, dict) and q.get("symbol") in want and isinstance(q.get("price"), (int, float)) and q["price"] > 0:
                    answered[q["symbol"]] = q
        for sym, q in answered.items():
            row = want[sym]
            v = row.get("value") if isinstance(row.get("value"), (int, float)) else row.get("price")
            ref = q.get("previousClose") if isinstance(q.get("previousClose"), (int, float)) and q["previousClose"] > 0 else q["price"]
            if isinstance(v, (int, float)) and v > 0:
                if abs(ref / v - 1) <= 0.03 or abs(q["price"] / v - 1) <= 0.03:
                    near += 1
                else:
                    far += 1
        say("asked FMP %d time(s) for %d symbols: it quotes %d of them; of those, %d within 3%% of the row's value, %d further away, %d rows without a comparable value" % (
            asked, len(targets), len(answered), near, far, len(answered) - near - far))
        types = {}
        for q in answered.values():
            types[str(q.get("exchange"))] = types.get(str(q.get("exchange")), 0) + 1
        say("FMP's exchanges for the ones it quotes: %s" % dict(sorted(types.items(), key=lambda kv: -kv[1])[:12]))
        r.kv(rows=len(rows), polygon_rows=len(poly), fmp_quotes=len(answered), near=near, far=far)
    return 0


if __name__ == "__main__":
    sys.exit(main())
