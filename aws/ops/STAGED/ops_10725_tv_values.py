"""ops 10725 (watchlist task, read only): TradingView's current value and description for every ticker the web search found a
free lead for (ops_10725_ids.json), so each lead can be held against it. Nothing is written."""
import json
import pathlib
import sys
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402


def main():
    ids = json.loads((ROOT / "aws/ops/STAGED/ops_10725_ids.json").read_text())
    cols = ["close", "description", "update_mode", "currency"]
    out = {}
    with report("ops_10725_tv_values") as r:
        for i in range(0, len(ids), 200):
            body = json.dumps({"symbols": {"tickers": ids[i:i + 200], "query": {"types": []}}, "columns": cols}).encode()
            for mk in ("economics2", "global", "america", "cfd", "crypto", "coin"):
                try:
                    req = urllib.request.Request("https://scanner.tradingview.com/%s/scan" % mk, data=body, headers={
                        "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/", "Content-Type": "application/json", "User-Agent": "Mozilla/5.0"})
                    with urllib.request.urlopen(req, timeout=40) as resp:
                        for row in json.loads(resp.read()).get("data") or []:
                            if row["d"] and row["d"][0] is not None:
                                out.setdefault(row["s"], row["d"])
                except Exception:  # noqa: BLE001
                    pass
        for t in ids:
            d = out.get(t)
            r.log("TV|%s|%s|%s|%s" % (t, d[0] if d else None, (d[1] or "")[:60] if d else "", d[3] if d else ""))
        r.kv(ids=len(ids), with_value=len(out))
        r.ok("%d of %d have a value" % (len(out), len(ids)))


if __name__ == "__main__":
    main()
