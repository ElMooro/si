"""ops 17239 - after 17238, READ-ONLY on our own request log: (1) does the address that used the leaked OPENBB key on Dec 3-4 (read from our private evidence file, never
printed) appear among this week's visitors, (2) who is the visitor that asked for the signed-in store from outside the owner's own network, (3) is the program still
trying. Sealed; evidence copied to the private folder."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import gzip
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/ops/STAGED", "aws/ops/ran"):
    sys.path.insert(0, str(ROOT / p))
import ops_17237_visitor_pages as v  # noqa: E402
import ops_17238_visitor_first_seen as f  # noqa: E402


def main():
    import boto3
    from ops_report import report
    import sealed_report
    s3, OUT, now = boto3.client("s3", region_name="us-east-1"), {}, datetime.now(timezone.utc)
    week, IP = now - timedelta(days=7) + timedelta(minutes=5), v.Q + "headers.cf-connecting-ip"
    text = gzip.decompress(s3.get_object(Bucket=v.PRIVATE, Key="evidence/openbb-key-2026-12-03/live-bucket-log-lines.gz")["Body"].read()).decode()
    ips = sorted(set(re.findall(r"\] (\d+\.\d+\.\d+\.\d+) ", text)))
    who = (v.ORG, "eq", "string", "BACK WAVES LIMITED - SG")
    jobs = [("openbb_" + str(i), (week, now, [(IP, "eq", "string", ip)], (v.ORG, v.UA)), {}) for i, ip in enumerate(ips[:5])]
    jobs += [("openbb_net_" + str(i), (week, now, [(IP, "starts_with", "string", ip.rsplit(".", 1)[0] + ".")], (v.ORG, v.UA)), {}) for i, ip in enumerate(ips[:5])]
    jobs += [("sg_status", (week, now, [who], (v.ST, v.PATH)), dict(limit=80)), ("sg_hours", (week, now, [who], ()), dict(gran=168)), ("sg_pages", (week, now, [who], (v.REF,)), dict(limit=60)), ("sg_ips", (week, now, [who], (IP, v.Q + "cf.city")), {}),
             ("owner_hours", (week, now, [(v.ORG, "starts_with", "string", "Troy")], ()), dict(gran=168)),
             ("userdata_ok", (week, now, [(v.U, "includes", "string", "/userdata/self"), (v.ST, "eq", "number", 200)], (v.ORG, v.UA, v.Q + "method")), {}),
             ("rented_first", (datetime(2026, 12, 24, 11, 0, tzinfo=timezone.utc), datetime(2026, 12, 24, 11, 30, tzinfo=timezone.utc), [(v.ORG, "regex", "string", "(?i)" + f.RENTED)], (v.REF, v.UA)), dict(limit=60)),
             ("last10", (now - timedelta(minutes=10), now, [], (v.ORG, v.ST)), dict(limit=40))]
    with report("ops_17239_visitor_ties") as r:
        r.heading("ops 17239 - ties to the leaked key and to the signed-in store (read only)")
        OUT["addresses"] = len(ips)
        for k, a, kw in jobs:
            try:
                OUT[k] = f.many(k, *a, **kw)
            except Exception as e:  # noqa: BLE001
                OUT[k] = "%s: %s" % (type(e).__name__, str(e)[:200])
            r.log("%s: %s" % (k, "read" if not isinstance(OUT[k], str) else OUT[k][:12]))
            time.sleep(1)
        body = json.dumps(OUT, default=str).encode()
        s3.put_object(Bucket=v.PRIVATE, Key=v.FOLDER + "ties-%s.json.gz" % now.strftime("%H%M"), Body=gzip.compress(body), ContentType="application/json", ContentEncoding="gzip", ServerSideEncryption="AES256")
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(body)).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        r.ok("read only; evidence kept in the private folder")


if __name__ == "__main__":
    raise SystemExit(main())
