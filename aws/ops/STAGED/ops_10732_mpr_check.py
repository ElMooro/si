"""ops 10732 (watchlist task, read only): what TradingView calls its <country>MPRYY rows and their values, beside what the vault
(data/tradingview.json) shows for them now, to see whether MPRYY is manufacturing production or producer prices. Nothing is written."""
import gzip
import json
import pathlib
import sys
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
CC = "BR CA CL CN FI GB HK IN JP KR KZ MY SA TW US DE FR IT ES".split()


def main():
    import boto3
    ids = ["ECONOMICS:%sMPRYY" % c for c in CC] + ["ECONOMICS:%sPPIYY" % c for c in CC] + ["ECONOMICS:%sIPYY" % c for c in CC]
    body = json.dumps({"symbols": {"tickers": ids, "query": {"types": []}}, "columns": ["close", "description"]}).encode()
    req = urllib.request.Request("https://scanner.tradingview.com/economics2/scan", data=body, headers={
        "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/", "Content-Type": "application/json", "User-Agent": "Mozilla/5.0"})
    tv = {row["s"]: row["d"] for row in json.loads(urllib.request.urlopen(req, timeout=40).read()).get("data") or []}
    b = boto3.client("s3").get_object(Bucket="justhodl-dashboard-live", Key="data/tradingview.json")["Body"].read()
    doc = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    keys = sorted(doc.keys())
    with report("ops_10732_mpr_check") as r:
        r.log("vault keys %s" % keys[:40])
        box = None
        for k in ("observations", "rows", "symbols", "series", "data"):
            if isinstance(doc.get(k), (dict, list)):
                box = doc[k]
                r.log("vault box %s type %s len %d" % (k, type(box).__name__, len(box)))
                break
        def vault(sym):
            if isinstance(box, dict):
                v = box.get(sym) or box.get("ECONOMICS:" + sym)
                return json.dumps(v)[:200] if v is not None else None
            if isinstance(box, list):
                for x in box:
                    if isinstance(x, dict) and (x.get("symbol") in (sym, "ECONOMICS:" + sym) or x.get("ticker") in (sym, "ECONOMICS:" + sym)):
                        return json.dumps(x)[:200]
            return None
        for c in CC:
            for fam in ("MPRYY", "PPIYY", "IPYY"):
                t = "ECONOMICS:%s%s" % (c, fam)
                d = tv.get(t)
                r.log("ROW|%s|tv=%s|%s|vault=%s" % (t, d[0] if d else None, (d[1] if d else "")[:60], vault(c + fam)))
        r.ok("checked")


if __name__ == "__main__":
    main()
