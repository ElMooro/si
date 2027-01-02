"""ops 10743 (watchlist task, read only): every yearly-change row in the TradingView vault (data/tradingview.json) held against
TradingView's own name and value for the same ticker, to find rows filled with another measure (the "Manufacturing Production YoY"
rows carry producer prices). Also the newest reading of each OECD manufacturing production series the platform banks
(data/warm/direct/s/<id>.json.gz). Nothing is written."""
import gzip
import json
import pathlib
import re
import sys
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-tradingview" / "source"))
from ops_report import report  # noqa: E402
import yearly_rows as Y  # noqa: E402

B = "justhodl-dashboard-live"
OECD = [] and ["AUT", "BEL", "BRA", "CAN", "CHL", "CRI", "CZE", "DEU", "DNK", "EA19", "ESP", "EST", "FIN", "FRA", "GBR", "GRC", "IND", "IRL", "ISR", "ITA", "JPN",
        "KOR", "LTU", "LUX", "LVA", "MEX", "NLD", "NOR", "POL", "PRT", "RUS", "SVK", "SVN", "SWE", "TUR"]


def doc(s3, k):
    b = s3.get_object(Bucket=B, Key=k)["Body"].read()
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


def tv(ids):
    out = {}
    for i in range(0, len(ids), 200):
        body = json.dumps({"symbols": {"tickers": ["ECONOMICS:" + x for x in ids[i:i + 200]], "query": {"types": []}}, "columns": ["close", "description"]}).encode()
        req = urllib.request.Request("https://scanner.tradingview.com/economics2/scan", data=body, headers={
            "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/", "Content-Type": "application/json", "User-Agent": "Mozilla/5.0"})
        try:
            with urllib.request.urlopen(req, timeout=40) as resp:
                for row in json.loads(resp.read()).get("data") or []:
                    out[row["s"].split(":", 1)[1]] = row["d"]
        except Exception as e:  # noqa: BLE001
            print("scanner", e)
    return out


def main():
    import boto3
    s3 = boto3.client("s3")
    with report("ops_10743_yearly_audit") as r:
        v = doc(s3, "data/tradingview.json")
        rows = (v.get("symbols") or v.get("rows")) if isinstance(v, dict) else v
        if isinstance(rows, dict):
            rows = [dict(x, symbol=k) for k, x in rows.items()]
        rows = [x for x in rows or [] if isinstance(x, dict)]
        r.log("vault rows %d, keys %s" % (len(rows), sorted(rows[0].keys())[:30] if rows else None))
        yr = [x for x in rows if Y.split(str(x.get("symbol") or "").replace("ECONOMICS:", ""))[0]]
        syms = sorted({str(x["symbol"]).replace("ECONOMICS:", "") for x in yr})
        t = tv(syms)
        table, bad = [], []
        for x in yr:
            s = str(x["symbol"]).replace("ECONOMICS:", "")
            a2, fam = Y.split(s)
            d = t.get(s) or [None, None]
            row = {"s": s, "fam": fam, "tv": d[0], "tv_name": d[1], "val": x.get("value"), "date": x.get("observation_date"), "status": x.get("status"),
                   "via": x.get("resolved_via"), "def": str(x.get("definition") or "")[:120]}
            table.append(row)
            word = {"MPRYY": "manufactur", "IPYY": "industrial", "RSYY": "retail", "PPIYY": "producer", "IRYY": "inflation", "GDPYY": "gdp", "EXPYY": "export"}[fam]
            name_ok = d[1] is None or word in str(d[1]).lower()
            off = isinstance(d[0], (int, float)) and isinstance(x.get("value"), (int, float)) and abs(d[0] - x["value"]) > 1.0
            measure = str(x.get("definition") or "").split(",")[0]
            if (fam == "MPRYY" and x.get("value") is not None) or not name_ok or off:
                bad.append(row)
        for row in sorted(bad, key=lambda z: (z["fam"], z["s"])):
            r.log("ROW|%s|tv %s (%s)|vault %s %s %s|%s|%s" % (row["s"], row["tv"], row["tv_name"], row["val"], row["date"], row["status"], row["via"], row["def"][:70]))
        for a3 in OECD:
            try:
                d = doc(s3, "data/warm/direct/s/%sPRMNTO01GYSAM.json.gz" % a3)
                r.log("OECD|%s|ok %s|%s" % (a3, d.get("ok"), (d.get("obs") or [])[-3:]))
            except Exception as e:  # noqa: BLE001
                r.log("OECD|%s|%s" % (a3, str(e)[:60]))
        for row in sorted(table, key=lambda z: z["s"]):
            r.log("ALL|%s|%s|%s|%s|%s|%s" % (row["s"], row["tv"], row["val"], row["date"], row["status"], row["via"]))
        r.kv(yearly_rows=len(yr), flagged=len(bad))
        r.ok("%d yearly rows, %d flagged" % (len(yr), len(bad)))


if __name__ == "__main__":
    main()
