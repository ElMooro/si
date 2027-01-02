"""ops 15704 - TradingView's own public data-coverage page, exchange by exchange (type, real-time price, delay), and whether five free
keys have been saved (names only, never a value).  Read only."""
import json
import os
import re
import sys
import urllib.request

import boto3

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from ops_report import report  # noqa: E402

with report("15704_tv_exchange_list_and_keys") as r:
    r.heading("ops 15704 TradingView exchange list, saved keys")
    ssm = boto3.client("ssm", region_name="us-east-1")
    names = ["/justhodl/estat/app-id", "/justhodl/bcch/api-token", "/justhodl/ecos/api-key", "/justhodl/evds/api-key", "/justhodl/inegi/token"]
    a = ssm.get_parameters(Names=names, WithDecryption=False)
    r.log("saved: %s" % [p["Name"] for p in a["Parameters"]])
    r.log("not saved: %s" % a["InvalidParameters"])
    html = urllib.request.urlopen(urllib.request.Request("https://www.tradingview.com/data-coverage/", headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"}), timeout=50).read().decode("utf-8", "replace")
    out, seen = [], set()

    def walk(x, group=None):
        if isinstance(x, dict):
            if x.get("exchange") and ("data_type" in x or "description" in x):
                k = (x.get("exchange"), x.get("name"), x.get("country_name"))
                if k not in seen:
                    seen.add(k)
                    out.append([x.get("exchange"), x.get("name"), re.sub(r"<[^>]+>", " ", str(x.get("description") or ""))[:160], x.get("data_type"), x.get("country_name"), x.get("cost"), x.get("realtime_values"), x.get("delay_values"), group])
            g = x.get("name") if isinstance(x.get("exchanges"), list) else group
            for v in x.values():
                walk(v, g)
        elif isinstance(x, list):
            for v in x:
                walk(v, group)
    for m in re.finditer(r'<script[^>]*type="application/(?:prs\.init-data\+)?json"[^>]*>(.*?)</script>', html, re.S):
        try:
            walk(json.loads(m.group(1)))
        except ValueError:
            continue
    r.log("exchanges listed: %d" % len(out))
    boto3.client("s3", region_name="us-east-1").put_object(Bucket="justhodl-dashboard-live", Key="data/natstats/_dev/tv-exchanges.json", Body=json.dumps(out, ensure_ascii=False).encode(), ContentType="application/json", CacheControl="no-store")
    r.ok("done")
