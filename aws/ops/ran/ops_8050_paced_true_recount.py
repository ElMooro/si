"""ops 8050: ops 8049 ran out of the 60 min lane in the loader (1,968 of 3,884); one quote round, shorter pauses.
Paced rerun of ops 8046 (Khalid "Lift it" 23:50 UTC Dec 15: run the rest slowly after the daily count resets). Stops if today's tv-bars count passes 12,000.
ops 8050 - READ-ONLY recount of the 4,046 watchlist ids that ops 7984 still found blank (after round 4: index breadth,
 alias lane, OpenFIGI, cache top-up), read exactly the way a watchlist
row reads them on chart.html (jh-tv-watchlist.js): /quote under the econ-map id or the row's chart route (quoteRoute),
then, without a price, the chart loader over the row's own candidates (barCands: econ-map id, or the US ticker, or the
click route from jhWatchlistRoute, then the id, the bare symbol where it names the same instrument, US front-month =F).

Why: ops 7641/7735 tried only the raw id and a bare symbol, not the route the row itself uses, so ids that chart through
an IMF / BIS / Eurostat / OECD / Cboe / FRED route counted as blank.  Khalid 2026-12-15 16:37 UTC: chart-pro already
mapped most of his TradingView tickers; this finds how many really are blank before more sources are wired in.
Writes nothing public; a few thousand series calls, paced well under the 20,000-an-hour guard line.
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

# the row's quote id and bar candidates, mirrored from jh-tv-watchlist.js (mapped / quoteRoute / chartTarget / barCands)
PLAN = r"""(ids) => { const W = window.JHTvWatchlist;
  const isExpr = (x) => { try { return !!(window.JHChartExpr && window.JHChartExpr.isExpr(x)); } catch (e) { return false; } };
  const BARE_OK = /^(TVC|BOATS|CFI|BMV|BIVA|CAPITALCOM|BINANCE|BINANCEUS|COINBASE|BITSTAMP|KRAKEN|BYBIT|GEMINI|BITFINEX|OKX|KUCOIN|CRYPTO)$/;
  const US_FUT = /^(CME|CME_MINI|CBOT|CBOT_MINI|NYMEX|NYMEX_MINI|COMEX|COMEX_MINI|ICEUS)$/;
  const target = (id) => { const m = /^(NASDAQ|NYSE|AMEX|ARCA|BATS|NYSEARCA|NYSEMKT|CBOE):([A-Z][A-Z0-9.]{0,6})$/i.exec(id); return m ? m[2].toUpperCase() : id; };
  const route = (id) => { try { return window.jhWatchlistRoute(id) || ''; } catch (e) { return ''; } };
  return ids.map((id) => { const m = W.mapped(id); if (m) return [id, m.id, [m.id], 'econ-map', m.id];
    const rt = (String(id).indexOf(':') > 0 && !isExpr(id)) ? route(id) : '';
    const qok = rt && rt !== id && /^([a-z][a-z0-9_]*|FRED|NYFED):/.test(rt) && !/^calc:/i.test(rt) && !isExpr(rt);
    const out = []; const add = (x) => { if (x && out.indexOf(x) < 0) out.push(x); };
    if (isExpr(id)) { add(id); return [id, id, out, 'spread', '']; }
    const t = target(id), cut = id.indexOf(':'), ns = cut > 0 ? id.slice(0, cut).toUpperCase() : '', bare = cut > 0 ? id.slice(cut + 1) : id;
    if (t !== id) add(t); else add(rt);
    add(id); if (BARE_OK.test(ns)) add(bare);
    if (US_FUT.test(ns) && /^[A-Z0-9]{1,4}1!$/.test(bare)) add(bare.replace(/1!$/, '') + '=F');
    return [id, qok ? rt : id, out, t !== id ? 'us-listing' : (rt ? 'route' : 'id-only'), rt]; }); }"""

LOAD = r"""async (todo) => {
  const isExpr = (x) => { try { return !!(window.JHChartExpr && window.JHChartExpr.isExpr(x)); } catch (e) { return false; } };
  const t = (b) => { if (!b) return null; let v = b.time; if (v && typeof v === 'object') return v.year + '-' + String(v.month).padStart(2, '0') + '-' + String(v.day).padStart(2, '0');
    if (typeof v === 'number') return new Date(v * (v < 1e11 ? 1000 : 1)).toISOString().slice(0, 10); return String(v).slice(0, 10); };
  const one = async ([id, cs]) => { for (const c of cs) { try {
      const p = isExpr(c) ? window.JHChartExpr.evaluate(c) : window.jhKlines(c, '1d');
      const r = await Promise.race([Promise.resolve(p), new Promise((res) => setTimeout(() => res('__to'), 20000))]);
      if (r === '__to') continue; const b = Array.isArray(r) ? r : r && (r.bars || r.data || r.d) || null;
      if (b && b.length) return [id, c, b.length, t(b[b.length - 1])]; } catch (e) {} } return [id, null, 0, null]; };
  const out = []; let i = 0; const work = async () => { while (i < todo.length) { const x = todo[i++]; out.push(await one(x)); } };
  await Promise.all([work(), work(), work(), work(), work(), work()]); return out; }"""


TVB_STOP = 12000   # stop well under the 20,000-a-day symdir -> tv-bars limit (breach at 23:19 UTC Dec 15, ops 8047/8048)


def tvbars_called_today():
    """Today's symdir -> tv-bars call count from the trigger ledger (None if it can't be read)."""
    try:
        import boto3
        from datetime import datetime, timezone
        day = datetime.now(timezone.utc).strftime("%Y%m%d")
        it = boto3.client("dynamodb", region_name="us-east-1").get_item(
            TableName="justhodl-event-breaker", Key={"pk": {"S": "called#justhodl-tv-bars#%s" % day}}).get("Item") or {}
        return int(it.get("n", {}).get("N", "0"))
    except Exception:  # noqa: BLE001
        return None


def main():
    from ops_report import report
    with report("ops_8050_paced_true_recount") as r:
        try:
            ids = sorted(json.loads((ROOT / "aws" / "ops" / "STAGED" / "ops_8046_still_blank_after_7984.json").read_text()))
            r.kv(ids_blank_in_ops_7984=len(ids))
            res = {i: {"q": False} for i in ids}
            sp = A.ensure_playwright(r.log)
            errors = []
            with sp() as p:
                br = A.launch(p, r.log)
                page = br.new_page(viewport={"width": 1440, "height": 900})
                page.on("pageerror", lambda e: errors.append(str(e)[:200]))

                def opened():
                    page.goto("%s/chart.html?nocache=%d" % (R.BASE, int(time.time())), wait_until="domcontentloaded", timeout=120000)
                    for _ in range(90):
                        if page.evaluate("() => typeof window.jhKlines === 'function' && typeof window.jhWatchlistRoute === 'function' && !!(window.JHTvWatchlist && window.JHTvWatchlist.mapped)"):
                            break
                        page.wait_for_timeout(1000)
                    page.evaluate("() => window.JHTvWatchlist.econMap()")
                    page.wait_for_timeout(6000)
                opened()
                for k in range(0, len(ids), 400):
                    for i, qid, cands, how, rt in page.evaluate(PLAN, ids[k:k + 400]):
                        res[i].update(qid=qid, cands=cands, how=how, route=rt)
                r.log("row plans: %s" % dict(Counter(v.get("how") for v in res.values())))

                # 1. /quote the way the row does: twenty quote ids to a request
                plain = [i for i in ids if res[i].get("how") != "spread"]
                r.log("tv-bars calls today before start: %s" % tvbars_called_today())
                for rnd in range(1):   # ops 8049: rounds 2-3 added 1 of 3,797 in 28 min
                    n_tv = tvbars_called_today()
                    if n_tv is not None and n_tv > TVB_STOP:
                        r.warn("tv-bars calls today %d over %d: quote rounds stopped" % (n_tv, TVB_STOP))
                        break
                    todo = [i for i in plain if not res[i]["q"]]
                    batches = [todo[k:k + 20] for k in range(0, len(todo), 20)]
                    with ThreadPoolExecutor(2) as ex:
                        for b, qs in zip(batches, ex.map(lambda bb: R.quote_batch([res[i]["qid"] for i in bb]), batches)):
                            up = {str(x).upper(): v for x, v in qs.items()}
                            for i in b:
                                q = qs.get(res[i]["qid"]) or up.get(str(res[i]["qid"]).upper())
                                if q and q.get("ok"):
                                    res[i].update(q=True, qd=q.get("last_date"), last=q.get("last"))
                    r.log("quote round %d: %d of %d priced" % (rnd + 1, sum(1 for i in plain if res[i]["q"]), len(plain)))

                # 2. the chart loader over the row's own candidates
                need = [i for i in ids if not res[i]["q"]]
                r.log("%d ids without a price go to the chart loader" % len(need))
                t0 = time.time()
                for k in range(0, len(need), 48):
                    n_tv = tvbars_called_today()
                    if n_tv is not None and n_tv > TVB_STOP:
                        r.warn("tv-bars calls today %d over %d: %d ids not tried" % (n_tv, TVB_STOP, len(need) - k))
                        break
                    if k:
                        time.sleep(4)
                    if time.time() - t0 > 36 * 60:
                        r.warn("time cap: %d ids not tried" % (len(need) - k))
                        break
                    try:
                        out = page.evaluate(LOAD, [[i, res[i]["cands"]] for i in need[k:k + 48]])
                    except Exception as exc:  # noqa: BLE001
                        r.warn("batch %d failed: %s" % (k, str(exc)[:120]))
                        opened()
                        continue
                    for i, c, n, last in out:
                        res[i].update(b=n, bc=c, bd=last, tried=True)
                    if k % 960 == 0:
                        r.log("  loader: %d / %d, %.0f s" % (k + 48, len(need), time.time() - t0))
                br.close()
            r.log("page errors: %d %s" % (len(errors), errors[:5]))

            by, hows = {}, {}
            for i, v in res.items():
                st = "quote" if v["q"] else "bars" if v.get("b") else ("none" if v.get("tried") else "untried")
                v["st"] = st
                by.setdefault(R.ns(i), Counter())[st] += 1
                hows.setdefault(v.get("how"), Counter())[st] += 1
            r.section("By namespace")
            for k in sorted(by, key=lambda x: -sum(by[x].values())):
                c = by[k]
                dead = sorted(i for i, v in res.items() if R.ns(i) == k and v["st"] in ("none", "untried"))
                r.log("%-14s %5d | quote %5d  bars %5d  none %5d  untried %4d | %s" % (k, sum(c.values()), c["quote"], c["bars"], c["none"], c["untried"], ", ".join(dead[:10])))
            r.section("By how the row reads the id")
            for k, c in hows.items():
                r.log("%-10s %s" % (k, dict(c)))
            r.section("Route providers that still show nothing")
            rp = Counter((v.get("route") or "").split(":")[0] for v in res.values() if v["st"] in ("none", "untried") and v.get("route"))
            r.log(json.dumps(rp.most_common(30)))
            compact = {i: [v["st"], v.get("how"), v.get("route"), v.get("qd") or v.get("bd"), v.get("bc") or (v.get("qid") if v["q"] else None)] for i, v in res.items()}
            A.embed(r, "census", compact)
            shows = sum(1 for v in res.values() if v["st"] in ("quote", "bars"))
            r.kv(show_data_now=shows, priced=sum(1 for v in res.values() if v["q"]), chart_only=sum(1 for v in res.values() if v["st"] == "bars"),
                 still_blank=sum(1 for v in res.values() if v["st"] == "none"), untried=sum(1 for v in res.values() if v["st"] == "untried"))
            r.ok("%d of the %d ids that ops 7984 still counted blank show data when read the way the row reads them" % (shows, len(ids)))
        except SystemExit:
            raise
        except Exception as e:  # noqa: BLE001
            r.fail("%s: %s" % (type(e).__name__, e))
            sys.exit(1)
    sys.exit(0)


if __name__ == "__main__":
    main()
