#!/usr/bin/env python3
"""ops 19915 - Bitview's series by family (CC BY 4.0, scripts welcome by its terms): names with their groups folded, to pick what the bank keeps."""
from pathlib import Path
import json
import re
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws/ops"))
from ops_report import report  # noqa: E402


def ask(u):
    with urllib.request.urlopen(urllib.request.Request("https://bitview.space" + u, headers={"User-Agent": "Mozilla/5.0 (research)"}), timeout=60) as f:
        return json.loads(f.read())


def walk(t, out, at=""):
    if isinstance(t, dict):
        if isinstance(t.get("name"), str) and isinstance(t.get("indexes"), list):
            out.append((at, t))
            return
        for k, v in t.items():
            walk(v, out, at + "/" + k)


COH = [(r"^age_[0-9a-z]+_to_[0-9a-z]+_", "AGE_"), (r"^age_(over|under|up_to)_[0-9a-z]+_", "AGO_"), (r"^balance_[0-9a-z]+_to_[0-9a-z]+_btc_", "BAL_"), (r"^balance_(over|under)_[0-9a-z]+_(btc|sats)_", "BAO_"), (r"^balance_[0-9a-z_]+?_(sats|btc)_", "BAX_"),
       (r"^(epoch|halving)_[0-9]+_", "EPO_"), (r"^(class|year|vintage)_?[0-9]{4}_", "YR_"), (r"^coin_?size_[0-9a-z_]+?_(btc|sats)_", "SIZE_"), (r"^utxo_[0-9a-z_]+?_(btc|sats)_", "UTX_"), (r"^(sth|lth)_", "TERM_"), (r"^p2[a-z0-9]+_", "P2_"), (r"^op_return_[a-z0-9_]+?_(?=fees|output|tx|count|data|share|vbytes)", "OPR_"),
       (r"_(1h|24h|1d|3d|1w|8d|2w|1m|2m|3m|6m|1y|2y|3y|4y|5y|6y|8y|10y|13d|21d|30d|34d|55d|89d|111d|144d|200d|350d|1w|2w|200w)(?=_|$)", "_W"), (r"_p[0-9_]+(?=_|$)", "_P"), (r"_[0-9]+(_[0-9]+)?(sd|pct)(?=_|$)", "_SD"), (r"_(plus|minus|m|p)_?[0-9_]+_?sd", "_SD")]
with report("ops_19915_bitview_families") as r:
    L = []
    walk(ask("/api/series"), L)
    day = [(a, t) for a, t in L if "day1" in t["indexes"] and t.get("type") not in ("string", "boolean")]
    r.log("series %d, daily %d" % (len(L), len(day)))
    fam = {}
    for a, t in day:
        n = t["name"]
        if re.search(r"rarity|bedrock", n):
            continue
        for p, s in COH:
            n = re.sub(p, s, n)
        f = fam.setdefault(n, [0, t["name"], (t.get("description") or "").split("\n")[0], a])
        f[0] += 1
    r.log("families %d" % len(fam))
    top = {}
    for n, (c, ex, d, a) in fam.items():
        top.setdefault("/".join(a.split("/")[1:3]), []).append((n, c, ex, d))
    for k, xs in top.items():
        r.log("## %s %d: %s" % (k, len(xs), " | ".join("%s*%d %s" % (n, c, ex if c > 1 else "") for n, c, ex, d in sorted(xs, key=lambda x: x[0])[:420])))
    x = ask("/api/series/bulk?series=sopr_24h,sth_realized_price,lth_supply&index=day1&start=-3")
    r.log("bulk %s" % json.dumps(x)[:900])
    x = ask("/api/series/sth_realized_price/day1/table?start=-2")
    r.log("table %s" % json.dumps(x)[:900])
    u = ask("/api/urpd")
    r.log("urpd %s" % json.dumps(u)[:600])
    u = ask("/api/urpd/all/latest")
    r.log("urpd all %s" % json.dumps(u)[:900])
