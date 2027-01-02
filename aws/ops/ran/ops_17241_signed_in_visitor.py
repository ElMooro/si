"""ops 17241 - READ-ONLY on our own request log: the visitor of 2026-12-24 10:37-10:52 UTC whose signed-in store calls were answered. Whose account was it: the owner's or
one of its own? What it asked for on each Worker, in order, with the language its browser names, and how many accounts keep a store (names of keys are counted, contents
never read). Token values are masked before anything is kept. Sealed; copied to the private evidence folder."""
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import gzip
import json
import os
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/ops/STAGED", "aws/ops/ran"):
    sys.path.insert(0, str(ROOT / p))
import ops_17237_visitor_pages as v  # noqa: E402
import ops_17238_visitor_first_seen as f  # noqa: E402


def mask(s):
    s = re.sub(r"eyJ[\w\-.]{20,}", "<token>", str(s))
    return re.sub(r"((?:token|code|key|apikey|access|refresh)[^=&]*=)[^&]+", r"\1<masked>", s, flags=re.I)[:220]


def main():
    import boto3
    from ops_report import report
    import sealed_report
    s3, OUT, now = boto3.client("s3", region_name="us-east-1"), {}, datetime.now(timezone.utc)
    a, b = datetime(2026, 12, 24, 10, 30, tzinfo=timezone.utc), datetime(2026, 12, 24, 11, 0, tzinfo=timezone.utc)
    who = (v.ORG, "eq", "string", "BACK WAVES LIMITED - SG")
    with report("ops_17241_signed_in_visitor") as r:
        r.heading("ops 17241 - the signed-in visitor of Dec 24 (read only)")
        for w in ("justhodl-data-proxy", "justhodl-ai-proxy", "justhodl-door"):
            ev = []
            for i in range(6):
                t = a + timedelta(minutes=5 * i)
                e = v.ask("sg%d" % i, t, t + timedelta(minutes=5), [who], view="events", limit=1000, service=w)
                if isinstance(e, str):
                    OUT[w + "_err%d" % i] = e[:200]
                    continue
                ev += e
                time.sleep(2)
            rows, heads = [], Counter()
            for e in ev:
                q = (((e.get("$workers") or {}).get("event") or {}).get("request")) or {}
                h = q.get("headers") or {}
                heads[json.dumps([h.get("accept-language"), h.get("sec-ch-ua"), h.get("sec-ch-ua-platform"), (q.get("cf") or {}).get("timezone"), "authorization" in h or "Authorization" in ((q.get("cf") or {}).get("requestHeaderNames") or [])])] += 1
                rows.append([e.get("timestamp"), q.get("method"), mask(q.get("url")), ((e["$workers"]["event"].get("response")) or {}).get("status"), mask(h.get("referer"))])
            rows.sort(key=lambda x: x[0] or 0)
            own = [x for x in rows if not re.search(r"/data/|\.js|\.css|ohlc|\.woff|\.svg|\.png", str(x[2]))]
            OUT[w] = {"n": len(rows), "heads": heads.most_common(8), "calls": own[:300], "pages": Counter(x[4] for x in rows).most_common(25)}
        keys, cur = Counter(), ""
        api = "https://api.cloudflare.com/client/v4/accounts/%s/storage/kv/namespaces/43a046649f05407dac2b9e50a489e2e9/keys?limit=1000&prefix=" % os.environ.get("CLOUDFLARE_ACCOUNT_ID", "")
        for p in ("u:", "anon:", "owner:", "ent:", "journal:"):
            d = json.loads(urllib.request.urlopen(urllib.request.Request(api + p, headers={"Authorization": "Bearer " + os.environ["CLOUDFLARE_API_TOKEN"]}), timeout=40).read())
            keys[p] = len(d["result"])
        OUT["stores"] = dict(keys)
        body = json.dumps(OUT, default=str).encode()
        s3.put_object(Bucket=v.PRIVATE, Key=v.FOLDER + "signed-in-visitor-%s.json.gz" % now.strftime("%H%M"), Body=gzip.compress(body), ContentType="application/json", ContentEncoding="gzip", ServerSideEncryption="AES256")
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(body)).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        r.ok("read only; evidence kept in the private folder")


if __name__ == "__main__":
    raise SystemExit(main())
