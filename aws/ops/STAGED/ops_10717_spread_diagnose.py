"""ops 10717 (watchlist task, read only): why 133 blank spread/ratio rows stay blank while their legs are not on the blank list.
Opens chart.html like a visitor and, for each expression, runs the page's own spread evaluator (JHChartExpr.evaluate) and then
looks at every leg the way the evaluator does (/series) and the way a single watchlist row does (econ map, router, jhKlines)."""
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
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"

LOOK = r"""async (todo) => {
  const E = window.JHChartExpr, W = window.JHTvWatchlist;
  const to = (p, ms) => Promise.race([Promise.resolve(p), new Promise((res) => setTimeout(() => res('__to'), ms))]);
  const nb = (r) => { const b = Array.isArray(r) ? r : r && (r.bars || r.data || r.d) || null; return b ? b.length : 0; };
  const one = async (x) => {
    const o = { id: x, legs: [] };
    try { const r = await to(E.evaluate(x), 25000); o.eval = r === '__to' ? 'timeout' : nb(r); if (r && r.src) o.src = String(r.src).slice(0, 160); }
    catch (e) { o.eval = 'error: ' + String(e && e.message || e).slice(0, 160); }
    let L = []; try { L = E.legs(x); } catch (e) {}
    for (const l of L) {
      const g = { leg: l };
      try { g.route = window.jhWatchlistRoute ? String(window.jhWatchlistRoute(l) || '') : ''; } catch (e) {}
      try { const m = W.mapped(l); g.mapped = m ? m.id : null; } catch (e) {}
      try { const d = await to(fetch('%PROXY%/series?id=' + encodeURIComponent(l)).then((r) => r.json()), 20000); g.series = d === '__to' ? 'timeout' : ((d && d.obs || []).length || ('err ' + String(d && d.error || '').slice(0, 80))); } catch (e) { g.series = 'fail'; }
      try { const r = await to(window.jhKlines(l, '1d'), 20000); g.kl = r === '__to' ? 'timeout' : nb(r); } catch (e) { g.kl = 'throw'; }
      if (g.mapped) { try { const r = await to(window.jhKlines(g.mapped, '1d'), 20000); g.kl_mapped = r === '__to' ? 'timeout' : nb(r); } catch (e) { g.kl_mapped = 'throw'; } }
      o.legs.push(g);
    }
    return o; };
  const out = []; let i = 0; const work = async () => { while (i < todo.length) { const x = todo[i++]; out.push(await one(x)); } };
  await Promise.all([work(), work(), work(), work()]); return out; }""".replace("%PROXY%", PROXY)


def main():
    from ops_report import report
    exprs = json.loads((ROOT / "aws/ops/STAGED/ops_10717_exprs.json").read_text())
    with report("ops_10717_spread_diagnose") as r:
        sp = A.ensure_playwright(r.log)
        with sp() as p:
            br = A.launch(p, r.log)
            page = br.new_page(viewport={"width": 1440, "height": 900})
            page.goto("%s/chart.html?nocache=%d" % (R.BASE, int(time.time())), wait_until="domcontentloaded", timeout=120000)
            for _ in range(90):
                if page.evaluate("() => typeof window.jhKlines === 'function' && typeof window.jhWatchlistRoute === 'function' && !!(window.JHTvWatchlist && window.JHTvWatchlist.mapped) && !!window.JHChartExpr"):
                    break
                page.wait_for_timeout(1000)
            page.evaluate("() => window.JHTvWatchlist.econMap()")
            page.wait_for_timeout(6000)
            res = []
            for k in range(0, len(exprs), 30):
                res += page.evaluate(LOOK, exprs[k:k + 30])
                r.log("done %d" % len(res))
            br.close()
        ok = [x for x in res if isinstance(x.get("eval"), int) and x["eval"] > 0]
        r.kv(exprs=len(exprs), evaluate_ok_now=len(ok))
        for x in res[:200]:
            r.log("%s | eval=%s | %s" % (x["id"], x.get("eval"), " ; ".join("%s r=%s m=%s s=%s k=%s km=%s" % (g["leg"], g.get("route"), g.get("mapped"), g.get("series"), g.get("kl"), g.get("kl_mapped")) for g in x["legs"]))[:400])
        r.ok("read only")


if __name__ == "__main__":
    main()
