#!/usr/bin/env python3
"""ops 7514 - read only: which pages Khalid starred and colour-tagged on justhodl.ai (account favourites).

Khalid, 2026-12-12 02:47 UTC: "Audit the engines at my favorite and see if they need to be updated and improved."

The site's star and colour tags sync to his account through the data proxy's /userdata route (Cloudflare KV
USER_DATA, keys u:<supabase uid>). This lists the signed-in blobs and prints only their starred pages, colour tags
and when they were last saved. No account id, e-mail or token is printed. Nothing is written.
"""
from pathlib import Path
import json
import os
import sys
from datetime import datetime, timezone

import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7514_favorites_read"
NS = "43a046649f05407dac2b9e50a489e2e9"  # wrangler.toml binding USER_DATA


def get(url, h, params=None):
    if params:
        url += "?" + urllib.parse.urlencode(params)
    req = urllib.request.Request(url, headers=h)
    with urllib.request.urlopen(req, timeout=30) as resp:
        return resp.read().decode("utf-8", "replace")


def main():
    from ops_report import report
    tok = os.environ.get("CLOUDFLARE_API_TOKEN", "")
    acct = os.environ.get("CLOUDFLARE_ACCOUNT_ID", "")
    with report(NAME) as r:
        r.heading("ops 7514 - starred and colour-tagged pages (read only)")
        if not tok or not acct:
            r.log("no Cloudflare credentials in this runner")
            return
        h = {"Authorization": "Bearer " + tok}
        base = "https://api.cloudflare.com/client/v4/accounts/%s/storage/kv/namespaces/%s" % (acct, NS)
        keys, cursor = [], None
        while True:
            p = {"prefix": "u:", "limit": 1000}
            if cursor:
                p["cursor"] = cursor
            j = json.loads(get(base + "/keys", h, p))
            if not j.get("success"):
                r.log("list failed: %s" % str(j.get("errors"))[:300])
                return
            keys += [k["name"] for k in j.get("result", [])]
            cursor = (j.get("result_info") or {}).get("cursor")
            if not cursor:
                break
        r.kv(signed_in_blobs=len(keys))
        for i, k in enumerate(keys, 1):
            text = get(base + "/values/" + urllib.parse.quote(k, safe=""), h)
            try:
                b = json.loads(text)
            except Exception:  # noqa: BLE001
                r.log("blob %d: not JSON" % i)
                continue
            r.section("account %d" % i)
            ts = b.get("updated_at")
            if isinstance(ts, (int, float)):
                r.log("saved %s" % datetime.fromtimestamp(ts / 1000, timezone.utc).isoformat())
            r.log("other keys: %s" % sorted(x for x in b.keys() if x not in ("favs", "tags", "theme", "updated_at", "v")))
            favs = b.get("favs") or []
            r.log("starred (%d): %s" % (len(favs), json.dumps(favs)))
            tags = b.get("tags") or {}
            r.log("colour tags (%d): %s" % (len(tags), json.dumps(tags)[:6000]))


if __name__ == "__main__":
    main()
