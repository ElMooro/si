"""Read today's sell signals (justhodl-sell-rules, data/sell-signals.json) from another engine.

    from sell_signals import read_sell_signals
    sig = read_sell_signals(s3_client)          # {"AAPL": {"v": "Watch", "why": "Cut", "fire": [...], "lv": {...}}, ...}
    sig.get("AAPL", {}).get("v")                # "Sell", "Watch", "Hold" or None when the symbol has no signal

v is the verdict (Sell when two or more rules that worked in the test since 1996 fire, Watch when one does or two
mixed ones do, Hold otherwise), why the kind of sale (Cut, Take profit, Rotate out, De-risk), fire the rules firing
now, lv the levels to watch (stop8, stop15, tp25, chand, trail20, ma50, ma200, ma10m). Never raises: a missing or
unreadable document gives {}.
"""
import gzip
import json
import os

KEY = "data/sell-signals.json"


def read_sell_signals(client, bucket=None):
    bucket = bucket or os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
    try:
        raw = client.get_object(Bucket=bucket, Key=KEY)["Body"].read()
        if raw[:2] == b"\x1f\x8b":
            raw = gzip.decompress(raw)
        doc = json.loads(raw)
    except Exception:  # noqa: BLE001
        return {}
    out = {}
    for r in doc.get("rows") or []:
        t = r.get("t") if isinstance(r, dict) else None
        if t:
            out[t] = {k: r.get(k) for k in ("v", "why", "fire", "grade", "lv", "px", "d0", "recheck", "cls")}
    return out
