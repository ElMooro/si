"""ops 7760 - read only. Two stale documents found by the Dec 14 week-ahead run:
(1) early-warning's bank-funding section failed and carries old figures; (2) data/earnings.json stops at Dec 11.
Print the section status, the last runs' log lines for bank-funding, the earnings calendars on hand, and what
FMP's stable earnings calendar answers for the coming week (field names and a few rows; no key printed)."""
from datetime import datetime, timezone, timedelta
from pathlib import Path
import json
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    now = datetime.now(timezone.utc)

    def doc(key):
        try:
            o = s3.get_object(Bucket=B, Key=key)
            raw = o["Body"].read()
            if raw[:2] == b"\x1f\x8b":
                import gzip
                raw = gzip.decompress(raw)
            return json.loads(raw), o["LastModified"]
        except Exception as exc:  # noqa: BLE001
            return {"_error": str(exc)[:200]}, None

    with report("ops_7760_funding_earnings_diag") as r:
        r.heading("ops 7760 - bank funding feed and earnings calendar (read only)")
        r.section("early-warning overview")
        ov, lm = doc("data/early-warning.json")
        r.kv(generated=ov.get("generated_at"), modified=str(lm), version=ov.get("version"))
        r.log(json.dumps((ov.get("sections") or {}).get("bank-funding"), default=str)[:1500])
        r.log("problems: " + json.dumps(ov.get("problems"), default=str)[:1500])
        bf, lm = doc("data/early-warning/bank-funding.json")
        r.kv(bf_generated=bf.get("generated_at"), bf_modified=str(lm), bf_as_of=bf.get("as_of"), bf_headline=str(bf.get("headline"))[:200])
        r.section("early-warning logs, last 4 days")
        t0 = int((now - timedelta(days=4)).timestamp() * 1000)
        for e in logs.filter_log_events(logGroupName="/aws/lambda/justhodl-early-warning", startTime=t0,
                                        filterPattern='?"bank-funding" ?REPORT ?Task ?ERROR', limit=200).get("events", []):
            r.log("%s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M:%S"), e["message"].strip()[:1200]))
        r.section("resolver answer for the two FHLB series")
        for sid in ("BOGZ1FL763169330Q", "BOGZ1FL403069330Q"):
            url = "https://justhodl-data-proxy.raafouis.workers.dev/series?id=fred:" + sid
            try:
                req = urllib.request.Request(url, headers={"User-Agent": "justhodl-ops/1.0"})
                body = urllib.request.urlopen(req, timeout=40).read()
                d = json.loads(body)
                rows = d.get("obs") or d.get("bars") or []
                r.log("%s: %d bytes, keys %s, %d rows, last %s" % (sid, len(body), list(d)[:12], len(rows), rows[-2:] if rows else None))
                if not rows:
                    r.log(body[:600].decode("utf-8", "replace"))
            except Exception as exc:  # noqa: BLE001
                r.warn("%s: %s" % (sid, str(exc)[:300]))
        for u in ("https://api.fdic.gov/banks/failures?limit=2&sort_by=FAILDATE&sort_order=DESC&fields=NAME,FAILDATE",):
            try:
                r.log("FDIC: " + urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "justhodl-ops/1.0"}), timeout=40).read()[:400].decode())
            except Exception as exc:  # noqa: BLE001
                r.warn("FDIC: %s" % str(exc)[:300])

        r.section("earnings documents on hand")
        for key in ("data/earnings.json", "data/benzinga-earnings-calendar.json", "data/finviz-earnings-calendar.json",
                    "data/catalyst-calendar.json"):
            d, lm = doc(key)
            r.log("%s modified %s top keys %s" % (key, lm, list(d)[:25] if isinstance(d, dict) else type(d).__name__))
            if isinstance(d, dict):
                r.log("  " + json.dumps({k: d.get(k) for k in ("generated_at", "as_of", "updated", "window_days", "status", "version", "count", "n")}, default=str))
                for k, v in d.items():
                    if isinstance(v, list) and v and isinstance(v[0], dict):
                        dates = sorted(str(x.get("date") or x.get("earnings_date") or "") for x in v)
                        r.log("  list %s: %d rows, dates %s..%s, row keys %s" % (k, len(v), dates[0] if dates else None, dates[-1] if dates else None, list(v[0])[:14]))
        r.section("earnings engine runs, last 4 days")
        for e in logs.filter_log_events(logGroupName="/aws/lambda/justhodl-earnings", startTime=t0, filterPattern="?REPORT ?earnings ?ERROR",
                                        limit=60).get("events", []):
            r.log("%s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M:%S"), e["message"].strip()[:300]))
        r.section("FMP stable earnings calendar, coming week")
        key = (lam.get_function_configuration(FunctionName="justhodl-earnings").get("Environment") or {}).get("Variables", {}).get("FMP_KEY", "")
        r.kv(fmp_key_present=bool(key))
        if key:
            a, b = (now.date()).isoformat(), (now.date() + timedelta(days=13)).isoformat()
            url = "https://financialmodelingprep.com/stable/earnings-calendar?from=%s&to=%s&apikey=%s" % (a, b, key)
            try:
                rows = json.loads(urllib.request.urlopen(url, timeout=60).read())
                r.log("%d rows %s..%s; keys %s" % (len(rows), a, b, list(rows[0]) if rows else None))
                for row in rows:
                    if row.get("symbol") in ("ORCL", "MU", "NKE", "ACN", "FDX", "LEN", "GIS", "DRI", "CCL", "CTAS"):
                        r.log("  " + json.dumps(row, default=str)[:300])
            except Exception as exc:  # noqa: BLE001
                r.warn("FMP: %s" % str(exc)[:200])


if __name__ == "__main__":
    main()
