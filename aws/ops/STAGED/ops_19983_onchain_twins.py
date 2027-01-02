"""ops 19983 - read only: which free series already in the system carry on for CryptoQuant's stopped ones (Khalid 2027-01-01 17:00 UTC "review all
the indicators and see if you can improve any"). Every CryptoQuant line on the chart is held against each series of Bitview, DefiLlama, Coin Metrics
(bitcoin, ether) and our crypto pages over the days both have: middle ratio, its spread, correlation of day to day moves. Nothing is written."""
from pathlib import Path
import gzip
import json
import math
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

B = "justhodl-dashboard-live"


def rows(o):
    """{day: value} from whatever shape a list of readings has"""
    out = {}
    for p in o or []:
        try:
            d, v = (p[0], p[1]) if isinstance(p, (list, tuple)) else (p.get("date") or p.get("d") or p.get("t") or p.get("time"), p.get("value", p.get("v", p.get("close"))))
            if isinstance(d, (int, float)):
                import datetime
                d = datetime.datetime.fromtimestamp(d / (1000 if d > 1e11 else 1), datetime.timezone.utc).strftime("%Y-%m-%d")
            v = float(v)
            if math.isfinite(v):
                out[str(d)[:10]] = v
        except Exception:  # noqa: BLE001
            continue
    return out


def find(doc, depth=0):
    """every {id: rows} inside a document"""
    got = {}
    if isinstance(doc, dict) and depth < 4:
        for k, v in doc.items():
            if isinstance(v, list) and len(v) > 60:
                r = rows(v)
                if len(r) > 60:
                    got[k] = r
            elif isinstance(v, dict):
                sub = find(v, depth + 1)
                if len(sub) == 1:
                    got[k] = list(sub.values())[0]
                else:
                    got.update({k + "/" + a: b for a, b in sub.items()})
    return got


with report("ops_19983_onchain_twins") as r:
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")

    def load(k):
        b = s3.get_object(Bucket=B, Key=k)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    old = {k: rows(list(zip(n.get("d") or [], n.get("v") or []))) for k, n in (load("data/cryptoquant-series.json").get("series") or {}).items() if isinstance(n, dict)}
    old = {k: v for k, v in old.items() if len(v) > 60}
    r.log("old series %d: %s" % (len(old), ", ".join("%s to %s" % (k, max(v)) for k, v in list(old.items())[:70]))[:3500])
    new = {}
    for slug in ("bitview", "cryptodesk", "defillama"):
        try:
            idx = load("data/warm/%s/series.json.gz" % slug.replace("cryptodesk", "crypto-desk"))
            docs = [idx] if idx.get("series") else [load(p) for p in idx.get("parts") or []]
            n = 0
            for d in docs:
                for s in d.get("series") or []:
                    o = rows(s.get("obs"))
                    if len(o) > 300:
                        new[slug + "/" + s["id"]] = (o, s.get("name"), s.get("unit"))
                        n += 1
            r.log("%s: %d series" % (slug, n))
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s" % (slug, str(e)[:120]))
    for c in ("btc", "eth"):
        d = load("data/warm/coinmetrics/a/%s.json.gz" % c)
        for k, v in (d.get("m") or {}).items():
            new["cm-%s/%s" % (c, k)] = (rows(v), k, "")
    def over(a, b, label):
        x, y = new.get(a, ({},))[0], new.get(b, ({},))[0]
        new[a + " over " + b] = ({d: x[d] / y[d] for d in x if y.get(d)}, label, "")
    over("bitview/lth_sopr_24h", "bitview/sth_sopr_24h", "long over short holders' SOPR")
    over("cm-btc/CapMrktCurUSD", "defillama/stablecoins.total", "bitcoin's value over all stablecoins")
    over("cm-btc/CapMrktCurUSD", "bitview/transfer_volume_sum_24h_usd", "value over a day of transfers")
    over("defillama/stablecoins.total", "cm-btc/CapMrktCurUSD", "stablecoins over bitcoin's value")
    r.log("cryptodesk: %s" % ", ".join(k for k in new if k.startswith("cryptodesk/"))[:2500])
    r.log("Coin Metrics: %s" % ", ".join(k for k in new if k.startswith("cm-btc")))
    r.log("names with sopr, nvt, velocity, difficulty, subsidy, utxo, transfer, miner: %s" % ", ".join(k for k in new if k.startswith("bitview/") and any(w in k for w in ("sopr", "nvt", "velocity", "difficulty", "subsidy", "utxo", "transfer_volume", "miner", "payment"))and "balance" not in k and "age_" not in k)[:3000])
    for k in sorted(old):
        a = old[k]
        best = []
        for name, (o, label, unit) in new.items():
            days = sorted(set(a) & set(o))
            if len(days) < 200 or max(o) < "2026-12-20":
                continue
            x = [a[d] for d in days]
            y = [o[d] for d in days]
            q = sorted(v / u for u, v in zip(x, y) if u)
            if len(q) < 150:
                continue
            m = q[len(q) // 2]
            lo, hi = q[len(q) // 10], q[len(q) * 9 // 10]
            dx = [x[i] - x[i - 1] for i in range(1, len(x))]
            dy = [y[i] - y[i - 1] for i in range(1, len(y))]
            mx, my = sum(dx) / len(dx), sum(dy) / len(dy)
            sx, sy = math.sqrt(sum((v - mx) ** 2 for v in dx)), math.sqrt(sum((v - my) ** 2 for v in dy))
            cor = sum((u - mx) * (v - my) for u, v in zip(dx, dy)) / (sx * sy) if sx and sy else 0
            spread = (hi - lo) / abs(m) if m else 9
            best.append((round(cor, 2), round(spread, 3), "%.4g" % m, name, label, len(o), min(o)))
        best.sort(key=lambda z: (-z[0], z[1]))
        tight = sorted((b for b in best if b[0] > 0.3), key=lambda z: z[1])[:2]
        r.log("%s (last %.5g): %s" % (k, a[max(a)], " | ".join(str(b) for b in best[:3] + [t for t in tight if t not in best[:3]])))
