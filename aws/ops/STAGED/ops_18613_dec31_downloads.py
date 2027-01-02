"""ops 18613 - READ-ONLY: the hour the second guard called a flood (81 GB, looked at 2026-12-31 04:37:38 UTC). Every access-log file that arrived in that hour is read (no sample), then
the night from 02:00 to now by a sample; whether anything is closed; the month so far. Sealed."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import unquote
import base64
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/lambdas/justhodl-spend-governor/source"):
    sys.path.insert(0, str(ROOT / p))
import s3_live as sl  # noqa: E402
import storage_writers as sw  # noqa: E402
LIVE, ACCOUNT, REGION, P = "justhodl-dashboard-live", "857687956942", "us-east-1", "justhodl-ops-private-857687956942"
LINE = re.compile(r'^\S+ \S+ \[([^\]]+)\] (\S+) (\S+) \S+ (\S+) (\S+) (?:"[^"]*"|-) (\S+) \S+ (\S+) (\S+) \S+ \S+ (?:"[^"]*"|-) "([^"]*)"')
T1 = datetime(2026, 12, 31, 4, 37, 39, tzinfo=timezone.utc)
T0 = T1 - timedelta(hours=1)


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import sealed_report
    cfg = Config(retries={"max_attempts": 8, "mode": "standard"}, max_pool_connections=80)
    s3, ce, OUT = boto3.client("s3", region_name=REGION, config=cfg), boto3.client("ce", region_name=REGION), {}
    with report("ops_18613_dec31_downloads") as r:
        r.heading("ops 18613 - the 81 GB hour (read only)")
        doc = lambda k: json.loads(s3.get_object(Bucket=P, Key="spend-governor/" + k)["Body"].read())
        for k in ("backstop.json", "backstop-flow.json"):
            try:
                OUT[k] = doc(k)
            except Exception as e:  # noqa: BLE001
                OUT[k] = str(e)[:100]
        st = doc("state.json")
        OUT["gov"] = {"stage": st.get("stage"), "updated": st.get("updated_at"), "th": (st.get("last") or {}).get("thresholds"), "held": [(e["id"], e["stage"]) for e in st["ledger"].values()]}
        try:
            OUT["block"] = s3.get_public_access_block(Bucket=LIVE)["PublicAccessBlockConfiguration"]
        except Exception as e:  # noqa: BLE001
            OUT["block"] = str(e)[:100]
        OUT["our_deny"] = [x.get("Sid") for x in json.loads(s3.get_bucket_policy(Bucket=LIVE)["Policy"])["Statement"]]
        lg = s3.get_bucket_logging(Bucket=LIVE)["LoggingEnabled"]
        today = datetime.now(timezone.utc)

        def listing(day_part):
            day, part = day_part
            head = "%s%s/%s/%s/%s/%s-00-00-00-%s" % (lg.get("TargetPrefix") or "", ACCOUNT, REGION, LIVE, day.replace("-", "/"), day, part)
            return [(o["Key"], o["Size"], o["LastModified"]) for page in s3.get_paginator("list_objects_v2").paginate(Bucket=lg["TargetBucket"], Prefix=head) for o in page.get("Contents") or []]
        parts = [x + y for x in "0123456789ABCDEF" for y in "0123456789ABCDEF"]
        with ThreadPoolExecutor(48) as ex:
            rows = {d: [x for z in ex.map(listing, [(d, q) for q in parts]) for x in z] for d in ("2026-12-30", "2026-12-31")}
        OUT["files"] = {d: len(v) for d, v in rows.items()}

        def read(item):
            return s3.get_object(Bucket=lg["TargetBucket"], Key=item[0])["Body"].read().decode("utf-8", "replace"), item[1]

        def tally(items, tag, hours=None):
            hour, who, big, n = Counter(), Counter(), [], Counter()
            with ThreadPoolExecutor(64) as ex:
                for text, w in ex.map(read, items):
                    for line in text.splitlines():
                        m = LINE.match(line)
                        if not m:
                            continue
                        at, ip, req, op, key, code, sent, _size, agent = m.groups()
                        if not sent.isdigit():
                            continue
                        kind, name = sw.writer_of(req) if req != "-" else ("public", "public")
                        if kind == "role" or name.startswith("s3-replication"):
                            continue
                        if hours and at[:11] != "31/Dec/2026":
                            continue
                        gb = w * int(sent) / 1024 ** 3
                        f = "/".join(unquote(unquote(key)).split("/")[:3])[:80]
                        hour[(at[:2], at[12:14], kind, name[:40])] += gb
                        who[(kind, name[:40], ip, agent[:120], f)] += gb
                        n[(kind, name[:40], ip, agent[:120], f)] += w
                        if gb > 0.2:
                            big.append((round(gb, 2), round(w, 1), at, ip, op, unquote(unquote(key))[:120], agent[:80]))
            OUT[tag] = {"gb": round(sum(hour.values()), 2), "hour": [[*k, round(v, 3)] for k, v in sorted(hour.items()) if v > .02],
                        "who": [[*k, round(v, 3), round(n[k])] for k, v in who.most_common(60)], "big": sorted(big, reverse=True)[:25]}
        flood = [(k, 1.0, s) for d in rows for k, s, t in rows[d] if T0 < t <= T1]
        OUT["flood_files"] = [len(flood), sum(x[2] for x in flood)]
        tally([(k, w) for k, w, _ in flood], "flood")
        r.log("every log file of that hour read: %d" % len(flood))
        sam = sw.Sampler(9000)
        for k, s, t in rows["2026-12-31"]:
            sam.add(k, s)
        tally(sam.picked(), "night", True)
        # what the guard's own reading says of the same hour, part by part (its 1/16 of the names, all 16)
        OUT["again"] = []
        for part in "0123456789ABCDEF":
            mine = [(k, s) for k, s, _w in [(a, c, b) for a, b, c in flood] if k.rsplit("-", 1)[-1][:1] == part]
            sm = sw.Sampler(400)
            for k, s in mine:
                sm.add(k, s)
            t = sl.empty()
            with ThreadPoolExecutor(32) as ex:
                for text, w in ex.map(read, sm.picked()):
                    sl.add(t, text, w)
            OUT["again"].append([part, len(mine), round(t["gb_out"] * 16, 2)])
        d1 = (today + timedelta(days=1)).date().isoformat()
        q = ce.get_cost_and_usage(TimePeriod={"Start": "2026-12-01", "End": d1}, Granularity="DAILY", Metrics=["UnblendedCost"])["ResultsByTime"]
        OUT["days"] = {x["TimePeriod"]["Start"][8:]: round(float(x["Total"]["UnblendedCost"]["Amount"]), 2) for x in q}
        q = ce.get_cost_and_usage(TimePeriod={"Start": "2026-12-28", "End": d1}, Granularity="DAILY", Metrics=["UnblendedCost", "UsageQuantity"], GroupBy=[{"Type": "DIMENSION", "Key": "USAGE_TYPE"}])["ResultsByTime"]
        OUT["types"] = {x["TimePeriod"]["Start"][8:]: sorted(((g["Keys"][0], round(float(g["Metrics"]["UnblendedCost"]["Amount"]), 2), round(float(g["Metrics"]["UsageQuantity"]["Amount"]), 1)) for g in x["Groups"]), key=lambda z: -z[1])[:12] for x in q}
        text = base64.b64encode(gzip.compress(json.dumps(OUT, default=str).encode())).decode()
        s3.put_object(Bucket=P, Key="evidence/2026-12-31-81gb-hour.json", Body=json.dumps(OUT, default=str).encode(), ServerSideEncryption="AES256")
        r.lines += ["<!-- SEALED", sealed_report.seal(text, (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        r.ok("read")


if __name__ == "__main__":
    raise SystemExit(main())
