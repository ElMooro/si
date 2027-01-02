#!/usr/bin/env python3
"""ops 19916 - Bitview: the cost basis map's address and shape, the daily list of names the bank would keep, and Polymarket's answer to each way of asking."""
from pathlib import Path
import json
import re
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws/ops"))
from ops_report import report  # noqa: E402


def ask(u, **h):
    try:
        with urllib.request.urlopen(urllib.request.Request(u, headers=dict({"User-Agent": "Mozilla/5.0 (research)"}, **h)), timeout=60) as f:
            return json.loads(f.read())
    except Exception as e:  # noqa: BLE001
        try:
            return "ERR %s %s" % (e, e.read()[:300])
        except Exception:  # noqa: BLE001
            return "ERR %s" % e


with report("ops_19916_bitview_urpd") as r:
    B = "https://bitview.space"
    o = ask(B + "/openapi.json")
    for p in ("/api/urpd/{cohort}", "/api/urpd/{cohort}/{point}", "/api/series/list", "/api/series/{series}/{index}"):
        g = o["paths"][p]["get"]
        r.log("%s %s | %s" % (p, (g.get("description") or "")[:500], [(q.get("name"), json.dumps(q.get("schema"))[:160], (q.get("description") or "")[:120]) for q in g.get("parameters", [])]))
    for u in ("/api/urpd/all", "/api/urpd/all/2026-12-30", "/api/urpd/all/2026-12-30?agg=lin1000", "/api/urpd/lth/2026-12-30"):
        x = ask(B + u)
        r.log("%s %d %s" % (u, len(json.dumps(x)), json.dumps(x)[:700]))
    x = ask(B + "/api/series/mvrv/day1?start=0")
    r.log("series %s %d %s" % (list(x)[:8] if isinstance(x, dict) else type(x), len(json.dumps(x)), json.dumps(x)[-200:]))
    x = ask(B + "/api/series/bulk?series=mvrv,nupl,mvrv_z&index=day1&start=-3&end=-1")
    r.log("bulk %s" % json.dumps(x)[:700])
    for u in ("https://gamma-api.polymarket.com/events?limit=2&active=true&closed=false&tag_slug=bitcoin&order=volume&ascending=false",):
        for h in ({"Accept": "application/json"}, {"Accept": "*/*"}, {}, {"Accept": "application/json, text/plain, */*"}, {"Accept": "text/html,application/json"}):
            r.log("poly %s %s" % (h, json.dumps(ask(u, **h))[:120]))
