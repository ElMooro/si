"""Read only: the IMF International Liquidity table is already banked (justhodl-imf-full -> data/warm/imf-full/src/IL.xml.gz) and
national-stats keeps gold held in reserves (fine troy ounces) per country in its ns-imf-money bank. How it is laid out, how many
countries, how far back, and the newest months, for a central bank gold book."""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

B = "justhodl-dashboard-live"

with report("ops_15102_cb_gold_bank_look") as r:
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    for k in ("data/warm/imf-full/src/IL.xml.gz", "data/warm/natstats/ns-imf-money/series.json.gz"):
        try:
            h = s3.head_object(Bucket=B, Key=k)
            r.log("%s: %d bytes, written %s" % (k, h["ContentLength"], h["LastModified"].isoformat()[:16]))
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s" % (k, type(e).__name__))
    raw = s3.get_object(Bucket=B, Key="data/warm/natstats/ns-imf-money/series.json.gz")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    r.log("top keys: %s" % (list(doc)[:10] if isinstance(doc, dict) else type(doc).__name__))
    ser = doc.get("series") if isinstance(doc, dict) and "series" in doc else doc
    items = list(ser.items()) if isinstance(ser, dict) else [(x.get("id"), x) for x in ser]
    r.log("series %d; first item shape: %s" % (len(items), json.dumps(items[0][1])[:600] if items else None))
    gold = [(k, v) for k, v in items if "RGV_REVS" in str(k)]
    r.log("gold series %d" % len(gold))

    def obs_of(v):
        o = v.get("obs") or v.get("o") or v.get("data") or []
        if isinstance(o, dict):
            o = sorted(o.items())
        return o
    spans = []
    for k, v in gold:
        o = obs_of(v)
        if o:
            spans.append((k, o[0][0], o[-1][0], len(o), o[-1][1], v.get("name") or v.get("n")))
    spans.sort(key=lambda x: -(x[4] or 0))
    for s in spans[:30]:
        r.log("gold %s" % (s,))
    r.log("earliest starts: %s" % sorted(spans, key=lambda x: x[1])[:8])
    r.log("newest months: %s" % sorted({s[2][:7] for s in spans})[-6:])
    for want in ("TRGMV_REVS", "RXF11_REVS", "TRGNV_REVS"):
        n = [k for k, _ in items if want in str(k)]
        r.log("%s series: %d, e.g. %s" % (want, len(n), n[:3]))
    r.ok("gold bank read")
