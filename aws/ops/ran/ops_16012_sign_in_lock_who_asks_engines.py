"""ops 16012 - read-only: which callers of our engine addresses the sign-in lock would refuse, from the engines' own log lines
since it started watching (the second half of ops 16009; the Workers' counts need the Cloudflare token and are left out).

The Workers' counts (KV door:seen:*, kinds of caller, no addresses) and the engines' log lines. Findings are committed
encrypted (checks/sealed_report.py)."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import ast
import json
import os
import re
import sys
import time
import traceback
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
import boto3  # noqa: E402
from botocore.config import Config  # noqa: E402

HOURS = 13
KV = "https://api.cloudflare.com/client/v4/accounts/%s/storage/kv/namespaces/43a046649f05407dac2b9e50a489e2e9" % os.environ.get("CLOUDFLARE_ACCOUNT_ID", "")
SRC = next(ROOT.glob("aws/ops/*/ops_16005_sign_in_lock_engine_addresses.py")).read_text()
ENGINES = ast.literal_eval(re.search(r"^ENGINES = (\{.*?^\})", SRC, re.S | re.M)[1])
logs = boto3.client("logs", region_name="us-east-1", config=Config(max_pool_connections=20, connect_timeout=10, read_timeout=30, retries={"max_attempts": 5}))


def cf(path):
    with urllib.request.urlopen(urllib.request.Request(KV + path, headers={"Authorization": "Bearer " + os.environ["CLOUDFLARE_API_TOKEN"]}), timeout=30) as f:
        return f.read()


def workers(out):
    keys, cursor = [], ""
    while True:
        d = json.loads(cf("/keys?prefix=door:seen:&limit=1000" + ("&cursor=" + cursor if cursor else "")))
        keys += [k["name"] for k in d["result"]]
        cursor = (d.get("result_info") or {}).get("cursor") or ""
        if not cursor:
            break
    out.append("%d counts, %s to %s" % (len(keys), min(keys, default="-")[-30:], max(keys, default="-")[-30:]))
    n = {}
    with ThreadPoolExecutor(12) as ex:
        for k, raw in zip(keys, ex.map(lambda k: cf("/values/" + urllib.parse.quote(k, safe="")), keys)):
            for who, c in json.loads(raw).items():
                n.setdefault(k.split(":")[2], Counter())[who] += c
    for name, c in n.items():
        out.append("\n%s: %d requests of %d kinds" % (name, sum(c.values()), len(c)))
        out.extend("  %6d  %s" % (v, k) for k, v in c.most_common(70))


def engine(name):
    c = Counter()
    try:
        for page in logs.get_paginator("filter_log_events").paginate(logGroupName="/aws/lambda/" + name, startTime=int((time.time() - HOURS * 3600) * 1000), filterPattern='"[door]"', PaginationConfig={"MaxItems": 3000}):
            for e in page["events"]:
                c[e["message"].strip()[:140]] += 1
    except Exception as e:  # noqa: BLE001
        c["%s %s" % (type(e).__name__, str(e)[:80])] += 1
    return name, c


def main():
    import sealed_report
    out, stopped = [], False
    with report("ops_16012_sign_in_lock_who_asks_engines") as rep:
        rep.heading("16012 - who the lock would refuse (it only watches)")
        for part in (lambda o: [o.append("%s  %s" % (n, dict(c.most_common(20)))) for n, c in ThreadPoolExecutor(8).map(engine, ENGINES) if c],):
            try:
                part(out)
            except Exception:  # noqa: BLE001
                stopped = True
                out.append("stopped " + traceback.format_exc()[-900:])
        rep.lines.append("```\n" + sealed_report.seal("\n".join(out)) + "```\n")
        rep.log("done, findings sealed")
    if stopped:
        sys.exit(1)


if __name__ == "__main__":
    main()
