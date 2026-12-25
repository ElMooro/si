"""ops 17237 - after 17235: Cloudflare keeps our own Workers' request log for some days and our token may read it. Read only on the site's side: which pages the
program opened, what it was answered, since when, and whether anything still gets through. What is relied on is copied to the private evidence folder
(evidence/scraper-2026-12-25/ in the private bucket); nothing else is written. Sealed: addresses and page lists never reach this public log."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import gzip
import json
import os
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
URL = "https://api.cloudflare.com/client/v4/accounts/%s/workers/observability/telemetry/query" % os.environ.get("CLOUDFLARE_ACCOUNT_ID", "")
PRIVATE, FOLDER = "justhodl-ops-private-857687956942", "evidence/scraper-2026-12-25/"
NOW = datetime.now(timezone.utc)
Q = "$workers.event.request."
UA, REF, ORG, ASN, U, PATH, ST = Q + "headers.user-agent", Q + "headers.referer", Q + "cf.asOrganization", Q + "cf.asn", Q + "url", Q + "path", "$workers.event.response.status"
LINUX, WIN = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36"


def ask(name, a, b, filters, groups=(), view="calculations", limit=1000, service="justhodl-data-proxy"):
    f = [{"key": "$metadata.service", "operation": "eq", "type": "string", "value": service}] + [{"key": k, "operation": o, "type": t, "value": v} for k, o, t, v in filters]
    body = {"queryId": "justhodl-" + name, "timeframe": {"from": int(a.timestamp() * 1000), "to": int(b.timestamp() * 1000)}, "view": view, "limit": min(limit, 2000), "dry": True,
            "parameters": {"datasets": ["cloudflare-workers"], "filters": f, "filterCombination": "and", "limit": min(limit, 2000)}}
    if view == "calculations":
        body["parameters"].update(calculations=[{"operator": "count", "alias": "n"}], groupBys=[{"type": "number" if g in (ASN, ST) else "string", "value": g} for g in groups])
    for i in range(4):
        try:
            with urllib.request.urlopen(urllib.request.Request(URL, data=json.dumps(body).encode(), headers={"Authorization": "Bearer " + os.environ["CLOUDFLARE_API_TOKEN"], "Content-Type": "application/json", "User-Agent": "justhodl-ops"}), timeout=90) as r:
                j = json.loads(r.read())["result"]
            if view == "events":
                return (j.get("events") or {}).get("events") or []
            c = (j.get("calculations") or [{}])[0]
            return {"rows": [[x.get("value", x.get("count"))] + [g.get("value") for g in x.get("groups") or []] for x in c.get("aggregates") or []],
                    "time": [[s.get("time"), sum((d.get("value") or 0) for d in s.get("data") or [])] for s in c.get("series") or []], "stats": j.get("statistics"), "raw": json.dumps(j)[:1500]}
        except urllib.error.HTTPError as e:
            text = e.read()[:300].decode("utf-8", "replace")
            if e.code in (429, 500, 502, 503) and i < 3:
                time.sleep(12)
                continue
            return "%s %s" % (e.code, text)


def main():
    import boto3
    from ops_report import report
    import sealed_report
    OUT, week = {}, NOW - timedelta(days=7)
    day = datetime(2026, 12, 25, tzinfo=timezone.utc)
    lin, win = (UA, "eq", "string", LINUX), (UA, "eq", "string", WIN)
    with report("ops_17237_visitor_pages") as r:
        r.heading("ops 17237 - the pages the program opened, from our own request log (read only)")
        jobs = {
            "all_days": (week, NOW, [], ()), "linux_days": (week, NOW, [lin], (ORG,)), "windows_days": (week, NOW, [win], (ORG,)),
            "linux_status": (day, NOW, [lin], (ST,)), "linux_pages": (day, NOW, [lin], (REF,)), "linux_pages_before": (week, day, [lin], (REF,)),
            "windows_pages": (datetime(2026, 12, 24, 10, tzinfo=timezone.utc), datetime(2026, 12, 24, 18, tzinfo=timezone.utc), [win], (REF, ORG)),
            "linux_ok_now": (datetime(2026, 12, 25, 15, 36, tzinfo=timezone.utc), NOW, [lin, (ST, "eq", "number", 200)], (ORG, ASN)),
            "refused_now": (datetime(2026, 12, 25, 15, 36, tzinfo=timezone.utc), NOW, [(ST, "eq", "number", 403)], (UA, ORG)),
            "ok_now_who": (datetime(2026, 12, 25, 15, 36, tzinfo=timezone.utc), NOW, [(ST, "eq", "number", 200)], (UA, ORG)),
            "linux_paths": (day, NOW, [lin, (ST, "eq", "number", 200)], (PATH,)),
            "linux_fmp": (day, NOW, [lin, (PATH, "eq", "string", "/fmp"), (ST, "eq", "number", 200)], (U,)),
            "linux_noncharts": (day, NOW, [lin, (REF, "not_includes", "string", "chart.html")], (REF,)),
        }
        for k, (a, b, f, g) in jobs.items():
            OUT[k] = ask(k, a, b, f, g, limit=2000)
            time.sleep(1)
        for k, words in (("asked_private", ("/userdata", "/owner", "sharadar", "/private", "/brain", "/admin", "/journal", "/ask")),):
            OUT[k] = {w: ask(k, day, NOW, [lin, (U, "includes", "string", w)], (U, ST), limit=50) for w in words}
        OUT["door_pages"] = ask("door", day, NOW, [lin], (U,), limit=2000, service="justhodl-door")
        for k, a, b, f in (("ev_first", datetime(2026, 12, 25, 3, 0, tzinfo=timezone.utc), datetime(2026, 12, 25, 3, 40, tzinfo=timezone.utc), [lin]), ("ev_windows", datetime(2026, 12, 24, 13, 5, tzinfo=timezone.utc), datetime(2026, 12, 24, 13, 25, tzinfo=timezone.utc), [win]),
                           ("ev_ecb", datetime(2026, 12, 25, 12, 40, tzinfo=timezone.utc), datetime(2026, 12, 25, 13, 40, tzinfo=timezone.utc), [lin, (PATH, "eq", "string", "/series")]), ("ev_now", NOW - timedelta(minutes=5), NOW, [lin])):
            OUT[k] = ask(k, a, b, f, view="events", limit=200)
        body = gzip.compress(json.dumps(OUT, default=str).encode())
        try:
            boto3.client("s3", region_name="us-east-1").put_object(Bucket=PRIVATE, Key=FOLDER + "site-request-log-%s.json.gz" % NOW.strftime("%H%M"), Body=body, ContentType="application/json", ContentEncoding="gzip", ServerSideEncryption="AES256")
            r.ok("evidence kept in the private folder")
        except Exception as e:  # noqa: BLE001
            r.log("evidence not written: %s" % type(e).__name__)
        for k, v in OUT.items():
            r.log("%s: %s" % (k, "read" if not isinstance(v, str) else "refused " + v[:3]))
        OUT = {k: v for k, v in OUT.items()}
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(OUT, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]


if __name__ == "__main__":
    raise SystemExit(main())
