"""ops 10716 (watchlist task, read only): the 43 free finds from the Dec 23 platform research. For each Cboe code, read Cboe's
own daily history (the same address symdir's "cboeq" alias kind reads) and compare its last close with TradingView's current
value; say whether the alias map already holds the row. Nasdaq index pages: test whether they answer from the runner.
Euronext rows are not read: Euronext's terms allow personal reading only; JustHodl's pages are open to others."""
import json
import pathlib
import sys
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"}


def http(url, data=None, headers=None, timeout=40):
    h = dict(UA, **(headers or {}))
    req = urllib.request.Request(url, data=data, headers=h)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, b""
    except Exception as e:  # noqa: BLE001
        return None, repr(e).encode()[:200]


def main():
    import boto3
    from ops_report import report
    ids = json.loads((ROOT / "aws/ops/STAGED/ops_10716_ids.json").read_text())
    s3 = boto3.client("s3")
    amap = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/warm/free-lanes/alias-map.json")["Body"].read())
    amap = amap.get("map") or amap
    with report("ops_10716_cboe_nasdaq_check") as r:
        tv = {}
        body = json.dumps({"symbols": {"tickers": ids, "query": {"types": []}}, "columns": ["close", "description", "update_mode"]}).encode()
        for mk in ("global", "america", "cfd"):
            st, raw = http("https://scanner.tradingview.com/%s/scan" % mk, data=body, headers={
                "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/", "Content-Type": "application/json"})
            if st == 200:
                for row in json.loads(raw).get("data") or []:
                    tv.setdefault(row["s"], row["d"])
        out = {}
        for i in ids:
            ns, sym = i.split(":", 1)
            rec = {"tv": tv.get(i), "alias": (amap.get(i) or {}).get("kind")}
            if ns.startswith("CBOE"):
                st, raw = http("https://cdn-api.cboe.com/api/global/delayed_quotes/charts/historical/_%s.json" % sym)
                try:
                    j = json.loads(raw)
                    rows = [x for x in j.get("data") or [] if x.get("close") not in (None, "")]
                    rec.update(cboe_n=len(rows), first=rows[0].get("date") if rows else None, last=rows[-1].get("date") if rows else None,
                               last_close=float(rows[-1]["close"]) if rows else None)
                except Exception:  # noqa: BLE001
                    rec.update(cboe_status=st)
            elif ns == "NASDAQ":
                st, raw = http("https://indexes.nasdaq.com/Index/History/%s" % sym)
                rec.update(nasdaq_status=st, nasdaq_bytes=len(raw or b""))
            else:
                rec["skipped"] = "Euronext terms: personal reading only"
            tvc = (rec.get("tv") or [None])[0]
            lc = rec.get("last_close")
            rec["equal"] = bool(tvc is not None and lc is not None and abs(tvc - lc) <= max(0.0051, abs(tvc) * 0.0005))
            out[i] = rec
            r.log("%s %s" % (i, json.dumps(rec)[:260]))
        r.kv(ids=len(ids), cboe_equal=sum(1 for v in out.values() if v["equal"]), already_in_alias_map=sum(1 for v in out.values() if v["alias"]))
        r.log("PACK " + json.dumps(out, separators=(",", ":")))
        r.ok("read only")


if __name__ == "__main__":
    main()
