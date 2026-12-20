"""ops 10361 - wire blank watchlist rows to the free Yahoo series found by ops 10360 (code spellings) and ops 10354-10356
(real names).  Khalid 2026-12-20 12:43 UTC: "Fill every single one you can fill"; 12:45: read each ticker as the real
instrument, not TradingView's name.

Rules: a candidate with 20+ daily bars in a year goes in as a plain Yahoo alias when TradingView's scanner close agrees
within 1.5% or, with no scanner close, when it is the same code under Yahoo's spelling (FTSE:X -> X.FGI, CBOEEU:X -> ^X
...) or Yahoo's own name equals the row's real name word for word.  A candidate with only today's value (Yahoo keeps no
history for many FTSE Russell and Cboe Europe codes) goes in as an "accum" alias (symdir free_lanes 2.7) on the same
tests: the row shows today's figure and its line grows a day at a time.  One Yahoo symbol claimed by two rows without a
scanner check is left out for both.  Every wired row is read back through JustHodl's series service; a row that does
not answer is taken back out.  Backs up the alias map first."""
import json
import pathlib
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def load(name, rel):
    import importlib.util as iu
    s = iu.spec_from_file_location(name, ROOT / rel)
    m = iu.module_from_spec(s)
    s.loader.exec_module(m)
    return m


def series(proxy, tid, need):
    req = urllib.request.Request(proxy + "/series?id=" + urllib.parse.quote(tid, safe="") + "&nocache=%d" % time.time(),
                                 headers={"User-Agent": "Mozilla/5.0 (JustHodl ops)"})
    try:
        with urllib.request.urlopen(req, timeout=90) as h:
            d = json.loads(h.read())
    except urllib.error.HTTPError as e:
        return False, "HTTP %s" % e.code
    except Exception as e:  # noqa: BLE001
        return False, type(e).__name__
    rows = d.get("ohlc") or []
    if d.get("id") != tid or d.get("via") or len(rows) < need:
        return False, "id=%s via=%s rows=%d" % (d.get("id"), d.get("via"), len(rows))
    return True, "%d rows %s..%s last %s" % (len(rows), rows[0][0], rows[-1][0], rows[-1][4])


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    P = load("p", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    A = load("e", "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    C = load("c", "aws/ops/STAGED/ops_10360_code_rule_all.py")
    N = load("n", "aws/ops/STAGED/ops_10354_real_name_match.py")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=300, connect_timeout=20, retries={"max_attempts": 0}))
    s3 = boto3.client("s3")
    rep = ROOT / "aws/ops/reports/latest"
    cr = P.unpack(rep / "ops_10360_code_rule_all.md", "cr")
    rn = {}
    for part in (1, 2, 3):
        try:
            rn.update(P.unpack(rep / ("ops_10354_real_name_match_part%d.md" % part), "rn"))
        except Exception:  # noqa: BLE001
            pass

    def warm(tid):
        try:
            res = lam.invoke(FunctionName="justhodl-symdir", InvocationType="RequestResponse",
                             Payload=json.dumps({"mode": "fmp-warm", "ids": [tid], "nocache": True, "budget_s": 120}).encode())
            return res.get("FunctionError") or "ok"
        except Exception as e:  # noqa: BLE001
            return type(e).__name__

    with report("ops_10361_wire_real_name_matches") as r:
        picks = {}
        for tid, cands in cr.items():
            ns, code = tid.split(":", 1)
            rule_syms = {ru.format(c=code, d=code.replace(".", "-")) for ru in C.RULES.get(ns, [])}
            info = rn.get(tid) or {}
            exact_names = {c[0] for c in info.get("cands") or [] if info.get("name") and N.norm(c[1]) == N.norm(info["name"]) and c[2] in ("INDEX", "CURRENCY")}
            for sym, nbars, last, tv, gap in cands:
                if not nbars or (gap is not None and gap > 0.015):
                    continue
                checked = gap is not None
                if not (checked or sym in rule_syms or sym in exact_names):
                    continue
                picks[tid] = {"symbol": sym, "bars": nbars, "last": last, "tv": tv, "gap": gap, "checked": checked,
                              "accum": nbars < 20, "how": "close" if checked else ("code" if sym in rule_syms else "name")}
                if nbars >= 20:
                    break
        dup = Counter(v["symbol"] for v in picks.values() if not v["checked"])
        drop_dup = [t for t, v in picks.items() if not v["checked"] and dup[v["symbol"]] > 1]
        for t in drop_dup:
            picks.pop(t)
        r.kv(candidates=len(cr), picked=len(picks), with_history=sum(1 for v in picks.values() if not v["accum"]),
             today_only=sum(1 for v in picks.values() if v["accum"]), dropped_shared_symbol=len(drop_dup))

        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
        s3.put_object(Bucket=P.BUCKET, Key="data/backups/alias-map-before-10361-%s.json" % stamp, Body=json.dumps(cur).encode(), ContentType="application/json")
        mp = cur.setdefault("map", {})
        new = {}
        for tid, v in picks.items():
            if tid in mp:
                continue
            e = {"kind": "yahoo", "symbol": v["symbol"], "name": (rn.get(tid) or {}).get("name") or tid,
                 "why": "same instrument on Yahoo (%s; ops 10361)" % {"close": "TradingView close agrees within %.2f%%" % (100 * (v["gap"] or 0)),
                                                                     "code": "same code under Yahoo's spelling",
                                                                     "name": "Yahoo's name equals the real name"}[v["how"]]}
            if v["accum"]:
                e["accum"] = True
            new[tid] = e
        mp.update(new)
        cur["built_by"] = (cur.get("built_by") or "") + " + 10361"
        cur["built_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
        r.kv(wired=len(new), alias_size=len(mp))
        probe = next((t for t in sorted(new) if not new[t].get("accum")), sorted(new)[0] if new else None)
        t0 = time.time()
        while probe and time.time() - t0 < 12 * 60:
            warm(probe)
            ok, msg = series(P.PROXY, probe, 1 if new[probe].get("accum") else 8)
            if ok:
                break
            r.log("waiting: %s" % msg[:100])
            time.sleep(60)
        res, t1 = {}, time.time()
        for tid in sorted(new):
            if time.time() - t1 > 35 * 60:
                r.warn("read-back time cap: %d left unread (kept)" % (len(new) - len(res)))
                break
            warm(tid)
            ok, msg = series(P.PROXY, tid, 1 if new[tid].get("accum") else 8)
            res[tid] = {"chart": ok, "msg": msg}
            if not ok:
                r.log("NOCHT %-26s %s" % (tid, msg[:120]))
            time.sleep(0.5)
        drop = [t for t, v in res.items() if not v["chart"]]
        if drop:
            cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
            for t in drop:
                cur.get("map", {}).pop(t, None)
            cur["built_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
        ok_n = sum(1 for v in res.values() if v["chart"])
        r.kv(read_back=len(res), answering=ok_n, dropped=len(drop),
             answering_with_history=sum(1 for t, v in res.items() if v["chart"] and not new[t].get("accum")),
             answering_today_only=sum(1 for t, v in res.items() if v["chart"] and new[t].get("accum")))
        for t, v in sorted(res.items())[:40]:
            if v["chart"]:
                r.log("ok %-26s %-16s %s" % (t, new[t]["symbol"], v["msg"][:90]))
        A.embed(r, "w61", {"picks": picks, "new": new, "res": res, "dropped": drop})
        r.ok("%d of %d wired rows answer" % (ok_n, len(new)))


if __name__ == "__main__":
    main()
