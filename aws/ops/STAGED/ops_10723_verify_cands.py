"""ops 10723 (watchlist task, read only): each candidate free source for a blank watchlist row (picks file given with --cands,
default ops_10723_cands.json) read through the very code the symbol directory serves alias rows with (free_lanes._alias_fetch),
its newest value set beside TradingView's current value for the row (scanner). Nothing is written."""
import importlib.util as iu
import json
import pathlib
import sys
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-symdir" / "source"))
from ops_report import report  # noqa: E402

B = "justhodl-dashboard-live"


def tv_values(ids):
    out = {}
    body = json.dumps({"symbols": {"tickers": ids, "query": {"types": []}}, "columns": ["close", "description", "update_mode"]}).encode()
    for mk in ("economics2", "global", "america", "cfd", "crypto", "coin"):
        try:
            req = urllib.request.Request("https://scanner.tradingview.com/%s/scan" % mk, data=body, headers={
                "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/", "Content-Type": "application/json",
                "User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=40) as r:
                for row in json.loads(r.read()).get("data") or []:
                    if row["d"] and row["d"][0] is not None:
                        out.setdefault(row["s"], row["d"])
        except Exception:  # noqa: BLE001
            pass
    return out


def main():
    import boto3
    s3 = boto3.client("s3")
    spec = iu.spec_from_file_location("fl", ROOT / "aws/lambdas/justhodl-symdir/source/free_lanes.py")
    F = iu.module_from_spec(spec)
    spec.loader.exec_module(F)
    cf = sys.argv[sys.argv.index("--cands") + 1] if "--cands" in sys.argv else "aws/ops/STAGED/ops_10723_cands.json"
    cands = json.loads((ROOT / cf).read_text())
    tv = tv_values(sorted(cands))
    res = {}
    with report("ops_10723_verify_" + pathlib.Path(cf).stem) as r:
        for t, e in cands.items():
            try:
                rows = F._alias_fetch(e, s3, B) or []
            except Exception as ex:  # noqa: BLE001
                rows, err = [], repr(ex)[:120]
            else:
                err = None
            last = rows[-1] if rows else None
            tvv = (tv.get(t) or [None])[0]
            lv = float(last[4]) if last else None
            ratio = (lv / tvv) if (lv and tvv) else None
            res[t] = {"n": len(rows), "first": rows[0][0] if rows else None, "last_date": last[0] if last else None, "last": lv, "tv": tvv,
                      "ratio": round(ratio, 6) if ratio else None, "err": err}
            r.log("%-26s n=%-5s %s..%s last=%s tv=%s ratio=%s %s" % (t, len(rows), res[t]["first"], res[t]["last_date"], lv, tvv, res[t]["ratio"], err or ""))
        r.kv(cands=len(cands), with_rows=sum(1 for v in res.values() if v["n"]), tv_values=sum(1 for v in res.values() if v["tv"] is not None))
        r.ok("checked %d" % len(cands))


if __name__ == "__main__":
    main()
