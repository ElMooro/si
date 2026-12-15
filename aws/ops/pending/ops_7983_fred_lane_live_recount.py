"""ops 7983 - READ-ONLY live proof of the FRED lane (ops 7739): every watchlist id on data/warm/free-lanes/fred-map.json
that was blank in the ops 7641 census, read the way the watchlist reads it (PROXY /quote) and, without a price, the
way the chart reads it (jhKlines in a real browser on justhodl.ai/chart.html).  About 1,300 ids: a few hundred
symdir calls, far under the 20,000-an-hour guard line.  Writes nothing public.
Khalid 2026-12-15: "Wire Freds free index series into my watchlist and scan fred for all my watchlist missing symbols."
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
_spec = importlib.util.spec_from_file_location("ops7735", str(ROOT / "aws" / "ops" / "ran" / "ops_7735_blank_watchlist_recount.py"))
R = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(R)
A = R.A


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_7983_fred_lane_live_recount") as r:
        try:
            m = json.loads(s3.get_object(Bucket=R.BUCKET, Key="data/warm/free-lanes/fred-map.json")["Body"].read()).get("map") or {}
            blank = set(json.loads((ROOT / "aws" / "ops" / "STAGED" / "ops_7731_blank_ids.json").read_text()))
            ids = sorted(i for i in blank if i.upper() in m)
            still = set(json.loads((ROOT / "aws" / "ops" / "STAGED" / "ops_7983_still_blank_after_7735.json").read_text()))
            r.kv(map_entries=len(m), blank_ids_on_map=len(ids), still_blank_after_ops_7735_on_map=sum(1 for i in ids if i in still))
            if not ids:
                r.fail("no blank ids on the FRED map")
                sys.exit(1)
            res = {i: {"q": False} for i in ids}
            for rnd in range(3):
                todo = [i for i in ids if not res[i]["q"]]
                batches = [todo[k:k + 20] for k in range(0, len(todo), 20)]
                with ThreadPoolExecutor(4) as ex:
                    for b, qs in zip(batches, ex.map(R.quote_batch, batches)):
                        up = {str(k).upper(): v for k, v in qs.items()}
                        for i in b:
                            q = qs.get(i) or up.get(i.upper())
                            if q and q.get("ok"):
                                res[i].update(q=True, qd=q.get("last_date"), last=q.get("last"))
                r.log("quote round %d: %d of %d priced" % (rnd + 1, sum(1 for i in ids if res[i]["q"]), len(ids)))
            sp = A.ensure_playwright(r.log)
            errors = []
            with sp() as p:
                br = A.launch(p, r.log)
                page = br.new_page(viewport={"width": 1440, "height": 900})
                page.on("pageerror", lambda e: errors.append(str(e)[:200]))
                page.goto("%s/chart.html?nocache=%d" % (R.BASE, int(time.time())), wait_until="domcontentloaded", timeout=120000)
                for _ in range(90):
                    if page.evaluate("() => typeof window.jhKlines === 'function' && !!(window.JHTvWatchlist && window.JHTvWatchlist.mapped)"):
                        break
                    page.wait_for_timeout(1000)
                page.wait_for_timeout(6000)
                for k in range(0, len(ids), 48):
                    try:
                        out = page.evaluate(R.BARS, ids[k:k + 48])
                    except Exception as exc:  # noqa: BLE001
                        r.warn("batch %d failed: %s" % (k, str(exc)[:120]))
                        page.goto("%s/chart.html?nocache=%d" % (R.BASE, int(time.time())), wait_until="domcontentloaded", timeout=120000)
                        page.wait_for_timeout(12000)
                        continue
                    for i, c, n, last, nc in out:
                        res[i].update(b=n, bc=c, bd=last)
                br.close()
            r.log("page errors: %d %s" % (len(errors), errors[:5]))
            by = {}
            for i, v in res.items():
                st = "both" if v["q"] and v.get("b") else "quote" if v["q"] else "chart" if v.get("b") else "none"
                by.setdefault(R.ns(i), Counter())[st] += 1
            r.section("By namespace: both = watchlist price and chart bars")
            for k in sorted(by, key=lambda x: -sum(by[x].values())):
                c = by[k]
                r.log("%-10s %5d | both %5d  quote only %4d  chart only %4d  none %4d" % (k, sum(c.values()), c["both"], c["quote"], c["chart"], c["none"]))
            shows = [i for i, v in res.items() if v["q"] or v.get("b")]
            none = sorted(i for i in ids if i not in shows)
            r.section("Still blank")
            r.log(", ".join(none[:300]))
            r.section("Sample that shows data")
            r.log("\n".join("%s price %s on %s, chart %s bars to %s" % (i, res[i].get("last"), res[i].get("qd"), res[i].get("b"), res[i].get("bd"))
                            for i in shows[::max(1, len(shows) // 30)]))
            new = [i for i in shows if i in still]
            r.kv(newly_filled=len(new), newly_filled_by_namespace=json.dumps(Counter(R.ns(i) for i in new)))
            r.kv(shows_data=len(shows), priced=sum(1 for v in res.values() if v["q"]), chart_bars=sum(1 for v in res.values() if v.get("b")), still_blank=len(none))
            (r.ok if new else r.fail)("%d ids that were still blank after ops 7735 now show data (%d of %d map ids show data)" % (len(new), len(shows), len(ids)))
        except SystemExit:
            raise
        except Exception as e:  # noqa: BLE001
            r.fail("%s: %s" % (type(e).__name__, e))
            sys.exit(1)
    sys.exit(0)


if __name__ == "__main__":
    main()
