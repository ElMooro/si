"""Read-only trace: why data/sp500.json lists 483 members without XOM. Compares today's 503 members (company book) with the
fundamental census matrix, the forensic screen's issuers, the census coverage and the fundamental-graphs cache. Writes nothing."""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

B = "justhodl-dashboard-live"


def get(s3, key):
    o = s3.get_object(Bucket=B, Key=key)
    raw = o["Body"].read()
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw), o["LastModified"].isoformat()


with report("ops_15068_sp500_members_trace") as r:
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    cb, t_cb = get(s3, "data/company-book.json")
    members = sorted({i["t"] for i in cb.get("index") or []})
    r.log("company book %s: %d members" % (t_cb, len(members)))
    sp, t_sp = get(s3, "data/sp500.json")
    spm = set((sp.get("members") or {}).keys()) if isinstance(sp.get("members"), dict) else set()
    r.log("sp500.json %s: %d members, diag census %s, reprice %s" % (t_sp, len(spm), json.dumps((sp.get("diag") or {}).get("census"))[:400], json.dumps((sp.get("diag") or {}).get("reprice"))[:300]))
    mx, t_mx = get(s3, "data/fundamental-census-matrix.json")
    tk = mx.get("tickers") or []
    mcap = (mx.get("cols") or {}).get("mcap") or []
    have = {t: (mcap[i] if i < len(mcap) else None) for i, t in enumerate(tk)}
    r.log("matrix %s: %d tickers, generated %s, mcap null for %d" % (t_mx, len(tk), mx.get("generated_at"), sum(1 for v in have.values() if not v)))
    not_in_mx = [t for t in members if t not in have and t.replace("-", ".") not in have]
    null_mcap = [t for t in members if have.get(t) in (None, 0)]
    r.log("members not in matrix (%d): %s" % (len(not_in_mx), not_in_mx))
    r.log("members in matrix with no market value (%d): %s" % (len(null_mcap), null_mcap[:60]))
    r.log("in matrix but not members (%d): %s" % (len([t for t in tk if t not in members]), [t for t in tk if t not in members][:40]))
    r.log("XOM: in matrix %s, mcap %s, in sp500.json %s" % ("XOM" in have, have.get("XOM"), "XOM" in spm))
    try:
        fs, t_fs = get(s3, "data/forensic-screen.json")
        iss = [v.get("symbol") for v in fs.get("issuers") or []]
        r.log("forensic-screen %s: generated %s, %d issuers; members missing (%d): %s" % (t_fs, fs.get("generated_at"), len(iss), len([t for t in members if t not in iss]), [t for t in members if t not in iss][:60]))
        r.log("forensic keys %s; XOM present %s" % (list(fs.keys())[:20], "XOM" in iss))
    except Exception as e:  # noqa: BLE001
        r.log("forensic-screen: %s" % str(e)[:200])
    try:
        ce, t_ce = get(s3, "data/fundamental-census.json")
        r.log("census %s: coverage %s" % (t_ce, json.dumps(ce.get("coverage"))[:900]))
        r.log("census dormant %s" % json.dumps(ce.get("dormant") or ce.get("dormant_names"))[:900])
    except Exception as e:  # noqa: BLE001
        r.log("census: %s" % str(e)[:200])
    for t in ["XOM"] + not_in_mx[:6]:
        try:
            o = s3.head_object(Bucket=B, Key="data/fundgraph/cache/%s_quarter_v21.json" % t)
            r.log("cache %s: %s, %d bytes" % (t, o["LastModified"].isoformat(), o["ContentLength"]))
        except Exception as e:  # noqa: BLE001
            r.log("cache %s: %s" % (t, type(e).__name__))
    try:
        h, _ = get(s3, "data/sp500-history.json")
        rows = h.get("rows") or h.get("history") or h
        sample = rows[-40:] if isinstance(rows, list) else list(rows.items())[-40:]
        r.log("history tail %s" % json.dumps(sample)[:2500])
    except Exception as e:  # noqa: BLE001
        r.log("history: %s" % str(e)[:200])
    try:
        v = s3.list_object_versions(Bucket=B, Prefix="data/fundamental-census-matrix.json", MaxKeys=30)
        r.log("matrix versions %s" % [(x["LastModified"].isoformat()[:16], x["Size"]) for x in v.get("Versions", [])][:30])
    except Exception as e:  # noqa: BLE001
        r.log("versions: %s" % str(e)[:160])
    r.ok("trace done")
    if False:
        sys.exit(1)
