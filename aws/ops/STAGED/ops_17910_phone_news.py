#!/usr/bin/env python3
"""ops 17910 - what the proxy's /news route answers for the markets of the phone's News screen (read only; counts and ages in the log,
the headlines themselves leave encrypted)."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import base64
import gzip
import json
import subprocess
import sys
import tempfile
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "shared")]
import jh_pass  # noqa: E402,F401
ASK = ["SPY", "QQQ", "TLT", "GLD", "USO", "UUP", "IBIT", "COIN", "KRE", "NVDA", "AAPL", "FXI", "HYG", "^GSPC", "BTCUSD"]


def one(t):
    try:
        r = urllib.request.Request("https://justhodl-data-proxy.raafouis.workers.dev/news?ticker=" + t.replace("^", "%5E"), headers={"User-Agent": "Mozilla/5.0 JustHodl-ops"})
        return t, json.load(urllib.request.urlopen(r, timeout=30))
    except Exception as e:  # noqa: BLE001
        return t, {"error": f"{type(e).__name__} {e}"[:200]}


def main():
    with ThreadPoolExecutor(5) as ex:
        got = dict(ex.map(one, ASK))
    for t, d in got.items():
        l = d.get("news") or []
        print(t, len(l), l[0]["date"] if l else d.get("error"), l[-1]["date"] if l else "", sorted({x.get("site") or "" for x in l})[:8])
    with tempfile.TemporaryDirectory() as d:
        a, b = Path(d) / "a", Path(d) / "b"
        a.write_bytes(gzip.compress(json.dumps(got).encode()))
        subprocess.run(["openssl", "cms", "-encrypt", "-binary", "-aes-256-cbc", "-outform", "DER", "-in", str(a), "-out", str(b), str(ROOT / "mobile" / "test" / "pictures.pem")], check=True)
        print("sealed notes " + base64.b64encode(b.read_bytes()).decode())


if __name__ == "__main__":
    main()
