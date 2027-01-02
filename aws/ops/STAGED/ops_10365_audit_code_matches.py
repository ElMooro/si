"""ops 10365 - second check on the rows ops 10361 wired by code spelling alone (no TradingView close to compare): a short
code can name another index on Yahoo (CBOE:SET is a Cboe index; Yahoo's ^SET is Thailand's SET).  For each such row,
Yahoo's own name for the symbol is compared with the row's real name from TradingView's search; a row whose names share
too few words is taken back out of the alias map.  Backs up the map first."""
import json
import pathlib
import re
import sys
import time
import urllib.parse

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
STOP = set("the index ind indx idx of and & inc co corp return total net price pr tr ntr usd eur gbp".split())


def words(s):
    return {w for w in re.sub(r"[^a-z0-9 ]", " ", str(s or "").lower()).split() if w not in STOP and len(w) > 1}


def main():
    import boto3
    import importlib.util as iu
    from ops_report import report

    def load(n, rel):
        s = iu.spec_from_file_location(n, ROOT / rel)
        m = iu.module_from_spec(s)
        s.loader.exec_module(m)
        return m
    P = load("p", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    A = load("e", "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    w61 = P.unpack(ROOT / "aws/ops/reports/latest/ops_10361_wire_real_name_matches.md", "w61")
    rn = {}
    for part in (1, 2, 3):
        try:
            rn.update(P.unpack(ROOT / "aws/ops/reports/latest" / ("ops_10354_real_name_match_part%d.md" % part), "rn"))
        except Exception:  # noqa: BLE001
            pass
    todo = sorted(t for t, v in w61["picks"].items() if v["how"] == "code" and t in w61["new"] and (w61["res"].get(t) or {}).get("chart"))
    s3 = boto3.client("s3")
    with report("ops_10365_audit_code_matches") as r:
        r.kv(code_only_rows=len(todo))
        verdict = {}
        for tid in todo:
            ns, code = tid.split(":", 1)
            sym = w61["picks"][tid]["symbol"]
            real = (rn.get(tid) or {}).get("name")
            if not real:
                try:
                    d = json.loads(P.http(P.PROXY + "/tv-search?" + urllib.parse.urlencode({"text": code, "exchange": ns}), timeout=25))
                    hit = next((x for x in d.get("symbols") or [] if x.get("symbol", "").upper() == code.upper()), None)
                    real = (hit or {}).get("description")
                except Exception:  # noqa: BLE001
                    real = None
                time.sleep(0.4)
            try:
                y = json.loads(P.http("https://query2.finance.yahoo.com/v1/finance/search?" + urllib.parse.urlencode({"q": sym, "quotesCount": 5, "newsCount": 0}), timeout=20))
                q = next((x for x in y.get("quotes") or [] if str(x.get("symbol", "")).upper() == sym.upper()), {})
                yname = q.get("longname") or q.get("shortname")
            except Exception:  # noqa: BLE001
                yname = None
            a, b = words(real), words(yname)
            share = len(a & b) / max(1, min(len(a), len(b))) if a and b else None
            keep = share is not None and share >= 0.5
            if ns == "FTSE" and sym.endswith(".FGI") and (share is None or share >= 0.34):
                keep = True                                      # FTSE Group's own code namespace on Yahoo
            verdict[tid] = {"symbol": sym, "real": real, "yahoo": yname, "share": share, "keep": keep}
            if not keep:
                r.log("drop %-24s %-14s real=%s | yahoo=%s" % (tid, sym, (real or "")[:50], (yname or "")[:50]))
            time.sleep(0.3)
        drop = [t for t, v in verdict.items() if not v["keep"]]
        cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
        s3.put_object(Bucket=P.BUCKET, Key="data/backups/alias-map-before-10365-%s.json" % time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()), Body=json.dumps(cur).encode())
        for t in drop:
            cur.get("map", {}).pop(t, None)
        cur["built_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
        r.kv(checked=len(verdict), kept=len(verdict) - len(drop), dropped=len(drop))
        A.embed(r, "a65", verdict)
        r.ok("%d code matches kept, %d taken out" % (len(verdict) - len(drop), len(drop)))


if __name__ == "__main__":
    main()
