"""ops 17238 - after 17237, READ-ONLY on the site's own request log: the first hour, the number of pages and addresses, who else filled the earlier busy hours of
this week, and who asked for the signed-in store. Evidence copied to the private folder. Sealed."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/ops/STAGED", "aws/ops/ran"):
    sys.path.insert(0, str(ROOT / p))
import ops_17237_visitor_pages as v  # noqa: E402

RENTED = "code200|egihosting|subnet digital|bright data|wookra|web2objects|^RCN$|datacamp|pilot fiber|wired isp|leaseweb usa|20 point|rodrigo|ace data"


def many(name, a, b, filters, groups=(), distinct=None, gran=None, service="justhodl-data-proxy", limit=500):
    """v.ask with a distinct count or time buckets."""
    import os
    import urllib.request
    import urllib.error
    f = [{"key": "$metadata.service", "operation": "eq", "type": "string", "value": service}] + [{"key": k, "operation": o, "type": t, "value": x} for k, o, t, x in filters]
    calc = [{"operator": "count", "alias": "n"}] + ([{"operator": "uniq", "key": distinct, "keyType": "string", "alias": "d"}] if distinct else [])
    body = {"queryId": "jh-" + name, "timeframe": {"from": int(a.timestamp() * 1000), "to": int(b.timestamp() * 1000)}, "view": "calculations", "limit": limit, "dry": True,
            "parameters": {"datasets": ["cloudflare-workers"], "filters": f, "filterCombination": "and", "limit": limit, "calculations": calc, "groupBys": [{"type": "string", "value": g} for g in groups]}}
    if gran:
        body["granularity"] = gran
    for i in range(6):
        try:
            with urllib.request.urlopen(urllib.request.Request(v.URL, data=json.dumps(body).encode(), headers={"Authorization": "Bearer " + os.environ["CLOUDFLARE_API_TOKEN"], "Content-Type": "application/json", "User-Agent": "justhodl-ops"}), timeout=90) as r:
                j = json.loads(r.read())["result"]
            out = {}
            for c in j.get("calculations") or []:
                out[c.get("alias") or c.get("calculation")] = {"rows": [[x.get("value")] + [g.get("value") for g in x.get("groups") or []] for x in c.get("aggregates") or []],
                                                               "time": [[s.get("time"), [[d.get("value")] + [g.get("value") for g in d.get("groups") or []] for d in s.get("data") or []]] for s in c.get("series") or []] if gran else None}
            return out
        except urllib.error.HTTPError as e:
            text = e.read()[:200].decode("utf-8", "replace")
            if e.code in (429, 500, 502, 503) and i < 5:
                time.sleep(25)
                continue
            return "%s %s" % (e.code, text)


def main():
    import boto3
    from ops_report import report
    import sealed_report
    OUT, now = {}, datetime.now(timezone.utc)
    week, U = now - timedelta(days=7) + timedelta(minutes=5), lambda d, h, m=0: datetime(2026, 12, d, h, m, tzinfo=timezone.utc)
    rented, lin, IP = (v.ORG, "regex", "string", "(?i)" + RENTED), (v.UA, "eq", "string", v.LINUX), v.Q + "headers.cf-connecting-ip"
    jobs = [("rented_hours", (week, now, [rented], (v.UA,)), dict(gran=168, limit=12)), ("rented_ua", (week, now, [rented], (v.UA,)), {}), ("rented_uniq", (week, now, [rented], ()), dict(distinct=v.REF)), ("rented_ips", (week, now, [rented], ()), dict(distinct=IP)),
            ("rented_pages_24", (U(24, 9), U(25, 0), [rented], (v.REF,)), dict(limit=600)), ("rented_pages_25a", (U(25, 0), U(25, 11), [rented], (v.REF,)), dict(limit=1500)), ("userdata", (week, now, [(v.U, "includes", "string", "/userdata/self")], (v.ORG, v.UA)), {}),
            ("busy_19", (U(19, 13), U(19, 17), [], (v.ORG, v.UA)), dict(limit=40)), ("busy_20", (U(20, 9), U(20, 20), [], (v.ORG, v.UA)), dict(limit=40)), ("busy_21", (U(21, 15), U(21, 20), [], (v.ORG, v.UA)), dict(limit=40)), ("busy_22", (U(22, 0), U(22, 6), [], (v.ORG, v.UA)), dict(limit=40)),
            ("busy_22_pages", (U(22, 4), U(22, 6), [], (v.REF, v.ORG)), dict(limit=60)), ("week_who", (week, now, [], (v.ORG,)), dict(limit=60)),
            ("symdir_who", (week, now, [(v.PATH, "in", "string", "/series,/quote,/symsearch,/browse,/ohlc,/yf-ohlc")], (v.ORG, v.PATH)), dict(limit=150)),
            ("fmp_rented", (week, now, [rented, (v.U, "includes", "string", "/fmp?")], ()), dict(distinct=v.U)), ("ohlc_rented", (week, now, [rented, (v.U, "includes", "string", "ohlc?")], ()), dict(distinct=v.U)),
            ("series_rented", (week, now, [rented, (v.U, "includes", "string", "/series?")], ()), dict(distinct=v.U)), ("files_rented", (week, now, [rented, (v.U, "includes", "string", "/data/")], ()), dict(distinct=v.U)),
            ("status_rented", (week, now, [rented], (v.ST,)), {}), ("country", (week, now, [rented], (v.Q + "cf.country",)), {}),
            ("door_in", (U(24, 9), U(25, 6), [rented], (v.REF,)), dict(service="justhodl-door", limit=60)), ("second", (U(25, 0), now, [], (v.ORG, v.UA)), dict(service="justhodl-second-address", limit=40))]
    with report("ops_17238_visitor_first_seen") as r:
        r.heading("ops 17238 - first seen, how many pages, and the week's other busy hours (read only)")
        for k, a, kw in jobs:
            try:
                OUT[k] = many(k, *a, **kw)
            except Exception as e:  # noqa: BLE001
                OUT[k] = "%s: %s" % (type(e).__name__, str(e)[:200])
            r.log("%s: %s" % (k, "read" if not isinstance(OUT[k], str) else OUT[k][:12]))
            time.sleep(1)
        body = json.dumps(OUT, default=str).encode()
        boto3.client("s3", region_name="us-east-1").put_object(Bucket=v.PRIVATE, Key=v.FOLDER + "first-seen-%s.json.gz" % now.strftime("%H%M"), Body=gzip.compress(body), ContentType="application/json", ContentEncoding="gzip", ServerSideEncryption="AES256")
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(body)).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        r.ok("read only; evidence kept in the private folder")


if __name__ == "__main__":
    raise SystemExit(main())
