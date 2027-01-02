"""ops 10363 - the SDR reference-rate rows (FX_IDC:XDRBRX, XDRDKX, XDRNOX, AUXXDR, SGDXDR): Yahoo gives today's value
under its currency spelling and it equals TradingView's forex close (ops 10357), but no history; wired as accum Yahoo
aliases (free_lanes 2.7) after the same close check, then read back.  Backs up the alias map first."""
import json
import pathlib
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
SDR = {"FX_IDC:XDRBRX": "XDRBRL=X", "FX_IDC:XDRDKX": "XDRDKK=X", "FX_IDC:XDRNOX": "XDRNOK=X", "FX_IDC:AUXXDR": "AUDXDR=X", "FX_IDC:SGDXDR": "SGDXDR=X"}


def main():
    import boto3
    import importlib.util as iu
    from ops_report import report
    s = iu.spec_from_file_location("p", ROOT / "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    P = iu.module_from_spec(s)
    s.loader.exec_module(P)
    w = iu.spec_from_file_location("w", ROOT / "aws/ops/STAGED/ops_10361_wire_real_name_matches.py")
    W = iu.module_from_spec(w)
    w.loader.exec_module(W)
    s3 = boto3.client("s3")
    with report("ops_10363_sdr_accum") as r:
        body = json.dumps({"symbols": {"tickers": list(SDR), "query": {"types": []}}, "columns": ["close", "description"]}).encode()
        tv = {x["s"]: x["d"] for x in json.loads(P.http("https://scanner.tradingview.com/forex/scan", data=body, headers={"Content-Type": "application/json"}, timeout=30)).get("data") or [] if x.get("d")}
        ok = {}
        for tid, y in SDR.items():
            cl = P.yahoo_closes(y)
            t = (tv.get(tid) or [None])[0]
            gap = abs(cl[-1] / t - 1) if (cl and t) else None
            r.log("%s %s yahoo %s tv %s gap %s" % (tid, y, cl[-1] if cl else None, t, gap))
            if gap is not None and gap <= 0.015:
                ok[tid] = {"kind": "yahoo", "symbol": y, "accum": True, "name": (tv[tid][1] or tid).title(),
                           "why": "Yahoo's value for the same SDR rate; TradingView close agrees within %.2f%% (ops 10363)" % (100 * gap)}
            time.sleep(0.8)
        cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
        s3.put_object(Bucket=P.BUCKET, Key="data/backups/alias-map-before-10363-%s.json" % time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()), Body=json.dumps(cur).encode())
        new = {k: v for k, v in ok.items() if k not in cur.setdefault("map", {})}
        cur["map"].update(new)
        cur["built_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
        time.sleep(30)
        res = {t: W.series(P.PROXY, t, 1) for t in new}
        for t, (good, msg) in res.items():
            r.log("%s %s %s" % ("ok" if good else "NOCHT", t, msg))
        bad = [t for t, (g, _) in res.items() if not g]
        if bad:
            cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
            for t in bad:
                cur["map"].pop(t, None)
            s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
        r.kv(wired=len(new), answering=len(new) - len(bad))
        r.ok("%d SDR rows answer" % (len(new) - len(bad)))


if __name__ == "__main__":
    main()
