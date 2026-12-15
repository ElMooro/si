"""ops 8009 - READ-ONLY recount (Dec 15) of the 6,616 watchlist ids still blank after ops 7735, on the live site: ops 7735's
exact method, rerun after the FRED lane, alias lane, CSI / official yields, OpenFIGI listings, the series-cache top-up and
justhodl-index-breadth went live, for the per-group report Khalid asked for ("half is just a lot", 2026-12-15 19:13 UTC).
It waits for ops 8008's index breadth file before counting.

Below, ops 7735's original notes:
ops 7735 - READ-ONLY recount of the 7,565 watchlist ids that showed no data in the ops 7641 census, on the live site.

Khalid 2026-12-13 20:47 UTC "Yes, do it" (FMP into the watchlist, free sources for the rest) and 20:50 UTC (fill every gap
from free sources or data already held).  After symdir's FMP lane (50ac4256) and free lanes (0af600be) were banked by
ops 7733/7734, this reruns ops 7641's exact method (PROXY /quote, then the chart's own jhKlines loader in a real browser)
over only the ids that were blank, and reports how many now show data.  Writes nothing public.
"""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
import gzip
import hashlib
import importlib.util
import json
import os
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
_spec = importlib.util.spec_from_file_location("ops6846", str(ROOT / "aws" / "ops" / "STAGED" / "ops_6846_sp500_chart_route_audit.py"))
A = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(A)
BASE, PROXY = A.BASE, A.PROXY
BUCKET = "justhodl-dashboard-live"
KV_NS = "43a046649f05407dac2b9e50a489e2e9"
UA = {"User-Agent": "Mozilla/5.0 jh-ops"}


def is_expr(s):
    return any(c in s for c in "/*+()") or (s.count(":") > 1 and "-" in s)


def ns(i):
    if is_expr(i):
        return "(spread)"
    return i.split(":")[0].upper() if ":" in i else "(bare)"


def items_of(L):
    return [s for s in (L.get("items") or L.get("symbols") or []) if isinstance(s, str) and s.strip() and not s.startswith("###")]


def selftest():
    assert ns("NASDAQ:AAPL") == "NASDAQ" and ns("SPY") == "(bare)" and ns("TVC:DXY/TVC:USOIL") == "(spread)"
    assert ns("CME:BTC1!-INDEX:BTCUSD") == "(spread)" and ns("FRED:BAMLH0A0HYM2") == "FRED"
    assert items_of({"items": ["###A", "X", " ", "Y"]}) == ["X", "Y"]


def cf(path):
    tok, acct = os.environ.get("CLOUDFLARE_API_TOKEN"), os.environ.get("CLOUDFLARE_ACCOUNT_ID")
    if not tok or not acct:
        raise RuntimeError("no Cloudflare credentials in this run")
    req = urllib.request.Request("https://api.cloudflare.com/client/v4/accounts/%s/storage/kv/namespaces/%s%s" % (acct, KV_NS, path),
                                 headers={"Authorization": "Bearer " + tok})
    return urllib.request.urlopen(req, timeout=60).read()


def quote_batch(ids):
    url = "%s/quote?ids=%s" % (PROXY, urllib.parse.quote(",".join(ids)))
    for attempt in range(3):
        try:
            d = json.loads(urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=40).read())
            return d.get("quotes") or {}
        except Exception:  # noqa: BLE001
            time.sleep(2 + attempt * 3)
    return {}


# the row's bar candidates (jh-tv-watchlist.js barCands) and its click route (route / chartTarget / JHChartExpr)
BARS = r"""async (ids) => {
  const W = window.JHTvWatchlist; try { await W.econMap(); } catch (e) {}
  const usx = /^(NASDAQ|NYSE|AMEX|ARCA|BATS|NYSEARCA|NYSEMKT|CBOE):([A-Z][A-Z0-9.]{0,6})$/i;
  const isExpr = (x) => { try { return !!(window.JHChartExpr && window.JHChartExpr.isExpr(x)); } catch (e) { return false; } };
  const cands = (id) => { const m = W.mapped(id); if (m) return [m.id]; const out = []; const add = (x) => { if (x && out.indexOf(x) < 0) out.push(x); };
    if (isExpr(id)) { add(id); return out; } const u = usx.exec(id); if (u) add(u[2].toUpperCase()); add(id); const bare = id.indexOf(':') > 0 ? id.split(':').pop() : id; add(bare);
    if (/\d*!$/.test(bare)) add(bare.replace(/\d*!$/, '') + '=F'); return out; };
  const t = (b) => { if (!b) return null; let v = b.time; if (v && typeof v === 'object') return v.year + '-' + String(v.month).padStart(2, '0') + '-' + String(v.day).padStart(2, '0');
    if (typeof v === 'number') return new Date(v * (v < 1e11 ? 1000 : 1)).toISOString().slice(0, 10); return String(v).slice(0, 10); };
  const one = async (id) => { const cs = cands(id); for (const c of cs) { try {
      const p = isExpr(c) ? window.JHChartExpr.evaluate(c) : window.jhKlines(c, '1d');
      const r = await Promise.race([Promise.resolve(p), new Promise((res) => setTimeout(() => res('__to'), 20000))]);
      if (r === '__to') continue; const b = Array.isArray(r) ? r : r && (r.bars || r.data || r.d) || null;
      if (b && b.length) return [id, c, b.length, t(b[b.length - 1]), cs.length]; } catch (e) {} } return [id, null, 0, null, cs.length]; };
  const out = []; let i = 0; const work = async () => { while (i < ids.length) { const id = ids[i++]; out.push(await one(id)); } };
  await Promise.all([work(), work(), work(), work(), work(), work()]); return out; }"""
ROUTE = r"""(ids) => ids.map(id => { const W = window.JHTvWatchlist; let how, h = null;
  const ex = !!(window.JHChartExpr && window.JHChartExpr.isExpr(id)); const m = W.mapped(id);
  if (m) { how = 'econ-map'; h = m.id; } else if (ex) how = 'spread';
  else if (/^(NASDAQ|NYSE|AMEX|ARCA|BATS|NYSEARCA|NYSEMKT|CBOE):([A-Z][A-Z0-9.]{0,6})$/i.test(id)) { how = 'us-listing'; h = id.split(':')[1]; }
  else if (/^[A-Z][A-Z0-9_]*:/.test(id) && !/^(X|C|I|CQ|CISS|DESK|DATA):/.test(id)) { how = 'router'; try { h = window.jhWatchlistRoute(id) || ''; } catch (e) { h = ''; } }
  else { how = 'direct'; h = id; } return [id, how, h]; })"""


def main():
    selftest()
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_8009_blank_watchlist_recount_dec15") as r:
        t0w = time.time()
        while time.time() - t0w < 3600:
            try:
                ib = json.loads(s3.get_object(Bucket=BUCKET, Key="data/warm/free-lanes/index-breadth.json")["Body"].read())
                if ib.get("written"):
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(60)
        now = datetime.now(timezone.utc)
        stamp = now.strftime("%Y%m%dT%H%M%SZ")
        r.heading("ops 7641 - every imported watchlist, and does each symbol show data (read-only), %s" % now.isoformat(timespec="minutes"))

        r.section("1. the TradingView lists the extension copied")
        tv = json.loads(s3.get_object(Bucket=BUCKET, Key="data/tv-watchlists.json")["Body"].read())
        tvl = tv.get("lists") or []
        if not tvl:
            r.fail("data/tv-watchlists.json has no lists - the census cannot run")
            sys.exit(1)
        tv_rows = sum(len(items_of(L)) for L in tvl)
        capped = [L.get("name") for L in tvl if len(L.get("symbols") or []) >= 500]
        r.log("%d lists, %d rows, written %s by %s; lists at the 500-symbol ingest cap: %d %s" % (len(tvl), tv_rows, tv.get("generated_at"), tv.get("source"), len(capped), capped))
        tv_names = {str(L.get("name") or "").strip().lower(): L for L in tvl}

        r.section("2. the chart's watchlists saved in his account (Cloudflare KV)")
        acct_lists = []
        kv_ok = False
        try:
            keys, cursor = [], ""
            while True:
                d = json.loads(cf("/keys?prefix=%s&limit=1000%s" % (urllib.parse.quote("userstore:"), "&cursor=" + cursor if cursor else "")))
                keys += [k.get("name") for k in (d.get("result") or [])]
                cursor = ((d.get("result_info") or {}).get("cursor")) or ""
                if not cursor:
                    break
            kv_ok = True
            r.log("%d userstore keys" % len(keys))
            for k in keys:
                parts = k.split(":")
                if len(parts) < 3:
                    continue
                uid, kind = parts[1], ":".join(parts[2:])
                who = hashlib.sha256(uid.encode()).hexdigest()[:8]
                if kind not in ("chart-watchlist", "chart-files"):
                    r.log("account %s key kind %s (not read)" % (who, kind[:40]))
                    continue
                raw = cf("/values/%s" % urllib.parse.quote(k, safe=""))
                s3.put_object(Bucket=BUCKET, Key="backups/watchlists/%s/kv-%s-%s.json.gz" % (stamp, who, kind), Body=gzip.compress(raw, 9),
                              ContentType="application/gzip")
                body = json.loads(raw)
                doc = body.get("doc") or {}
                saved = body.get("updated_at") or body.get("saved_at")
                saved_s = datetime.fromtimestamp(saved / 1000, timezone.utc).isoformat(timespec="minutes") if isinstance(saved, (int, float)) and saved > 1e11 else saved
                if kind == "chart-files":
                    files = doc if isinstance(doc, list) else (doc.get("files") or doc.get("index") or list(doc.values()) if isinstance(doc, dict) else [])
                    r.log("account %s imported files: %d, saved %s; %s" % (who, len(files) if hasattr(files, "__len__") else -1, saved_s,
                                                                         json.dumps([{x: f.get(x) for x in ("id", "name", "rows", "n", "kind", "cols") if isinstance(f, dict) and x in f} for f in (files[:30] if isinstance(files, list) else [])])[:1500]))
                    continue
                lists = doc.get("lists") or {}
                order = doc.get("order") or list(lists)
                n_items = sum(len(items_of(L)) for L in lists.values() if isinstance(L, dict))
                origins = Counter(str((L or {}).get("origin")) for L in lists.values() if isinstance(L, dict))
                r.log("account %s: %d lists, %d rows, saved %s, seeded %s, origins %s, flags %d, aliases %d, stars %d" % (
                    who, len(lists), n_items, saved_s, doc.get("seeded"), dict(origins), len(doc.get("flags") or {}), len(doc.get("alias") or {}), len(doc.get("stars") or [])))
                not_tv, short = [], []
                for lid in order:
                    L = lists.get(lid)
                    if not isinstance(L, dict):
                        continue
                    acct_lists.append({"who": who, "name": L.get("name"), "origin": L.get("origin"), "items": items_of(L)})
                    t = tv_names.get(str(L.get("name") or "").strip().lower())
                    if not t:
                        not_tv.append("%s (%d, %s)" % (L.get("name"), len(items_of(L)), L.get("origin")))
                    elif len(items_of(L)) < len(items_of(t)):
                        short.append("%s (%d of %d)" % (L.get("name"), len(items_of(L)), len(items_of(t))))
                names = {str((L or {}).get("name") or "").strip().lower() for L in lists.values() if isinstance(L, dict)}
                missing = [L.get("name") for L in tvl if str(L.get("name") or "").strip().lower() not in names]
                r.log("account %s: lists not among the TradingView copy: %d %s" % (who, len(not_tv), not_tv[:80]))
                r.log("account %s: TradingView lists missing from the account: %d %s" % (who, len(missing), missing[:60]))
                r.log("account %s: lists with fewer rows than the TradingView copy: %d %s" % (who, len(short), short[:40]))
        except Exception as exc:  # noqa: BLE001
            r.warn("account store not read: %s" % str(exc)[:200])

        r.section("3. every distinct symbol: price from /quote, else bars from the chart loader, and the click route")
        ids = set()
        for L in tvl:
            ids.update(items_of(L))
        for L in acct_lists:
            ids.update(L["items"])
        ids = sorted(ids)
        blank = set(json.loads((ROOT / "aws" / "ops" / "STAGED" / "ops_7983_still_blank_after_7735.json").read_text()))
        r.log("%d distinct ids now; %d were still blank after ops 7735" % (len(ids), len(blank)))
        ids = [i for i in ids if i in blank]
        r.log("%d distinct ids (TradingView copy + account)" % len(ids))
        res = {i: {"q": False} for i in ids}
        plain = [i for i in ids if ns(i) != "(spread)"]
        for rnd in range(3):
            todo = [i for i in plain if not res[i]["q"]]
            batches = [todo[k:k + 20] for k in range(0, len(todo), 20)]
            with ThreadPoolExecutor(8) as ex:
                for b, qs in zip(batches, ex.map(quote_batch, batches)):
                    up = {str(k).upper(): v for k, v in qs.items()}
                    for i in b:
                        q = qs.get(i) or up.get(i.upper())
                        if q and q.get("ok"):
                            res[i].update(q=True, qd=q.get("last_date"), qn=q.get("n"))
            r.log("quote round %d: %d of %d plain ids priced" % (rnd + 1, sum(1 for i in plain if res[i]["q"]), len(plain)))

        sp = A.ensure_playwright(r.log)
        errors = []
        with sp() as p:
            br = A.launch(p, r.log)
            page = br.new_page(viewport={"width": 1440, "height": 900})
            page.on("pageerror", lambda e: errors.append(str(e)[:200]))
            page.goto("%s/chart.html?nocache=%d" % (BASE, int(time.time())), wait_until="domcontentloaded", timeout=120000)
            for _ in range(90):
                ok = page.evaluate("() => typeof window.jhKlines === 'function' && typeof window.jhWatchlistRoute === 'function' && !!(window.JHTvWatchlist && window.JHTvWatchlist.mapped)")
                if ok:
                    break
                page.wait_for_timeout(1000)
            page.wait_for_timeout(6000)
            for k in range(0, len(ids), 500):
                for i, how, h in page.evaluate(ROUTE, ids[k:k + 500]):
                    res[i].update(how=how, route=h)
            r.log("click routes: %s; router ids with no route: %d" % (dict(Counter(v.get("how") for v in res.values())), sum(1 for v in res.values() if v.get("how") == "router" and not v.get("route"))))
            need = [i for i in ids if not res[i]["q"]]
            r.log("%d ids without a /quote price go to the chart loader" % len(need))
            t0 = time.time()
            for k in range(0, len(need), 48):
                if time.time() - t0 > 45 * 60:
                    r.warn("time cap: %d ids not tried" % (len(need) - k))
                    break
                try:
                    out = page.evaluate(BARS, need[k:k + 48])
                except Exception as exc:  # noqa: BLE001
                    r.warn("batch %d failed: %s" % (k, str(exc)[:120]))
                    page.goto("%s/chart.html?nocache=%d" % (BASE, int(time.time())), wait_until="domcontentloaded", timeout=120000)
                    page.wait_for_timeout(12000)
                    continue
                for i, c, n, last, nc in out:
                    res[i].update(b=n, bc=c, bd=last, tried=True)
                if k % 960 == 0:
                    r.log("  loader: %d / %d tried, %.0f s" % (k + 48, len(need), time.time() - t0))
            br.close()
        r.log("page errors: %d %s" % (len(errors), errors[:5]))

        r.section("4. result by namespace")
        by = defaultdict(Counter)
        for i, v in res.items():
            st = "quote" if v["q"] else ("bars" if v.get("b") else ("untried" if not v.get("tried") else "none"))
            v["st"] = st
            by[ns(i)][st] += 1
            by["ALL"][st] += 1
        for k in sorted(by, key=lambda x: -sum(by[x].values())):
            c = by[k]
            tot = sum(c.values())
            dead = [i for i, v in res.items() if ns(i) == k and v["st"] in ("none", "untried")]
            r.log("%-14s %5d | quote %5d  bars %5d  none %5d  untried %4d | %s" % (k, tot, c["quote"], c["bars"], c["none"], c["untried"], ", ".join(dead[:8])))
        # rows per list that show no data
        lists_dead = []
        for L in tvl:
            it = items_of(L)
            d = sum(1 for i in it if res.get(i, {}).get("st") in ("none", "untried"))
            if d:
                lists_dead.append((d, len(it), L.get("name")))
        lists_dead.sort(reverse=True)
        r.log("lists with at least one row showing no data: %d of %d; worst: %s" % (len(lists_dead), len(tvl), lists_dead[:25]))
        full = {"at": now.isoformat(), "res": res, "acct_lists": [{k: v for k, v in L.items() if k != "items"} | {"n": len(L["items"])} for L in acct_lists]}
        s3.put_object(Bucket=BUCKET, Key="backups/watchlists/%s/blank-recount-8009.json.gz" % stamp, Body=gzip.compress(json.dumps(full, default=str).encode(), 9), ContentType="application/gzip")
        r.log("full result: backups/watchlists/%s/census.json.gz" % stamp)
        compact = {i: [v["st"], v.get("how"), v.get("route"), v.get("qd") or v.get("bd"), v.get("bc")] for i, v in res.items()}
        A.embed(r, "census", compact)
        r.kv(lists_tv=len(tvl), rows_tv=tv_rows, account_read=kv_ok, account_lists=len(acct_lists), ids=len(ids), quote=by["ALL"]["quote"], bars=by["ALL"]["bars"],
             none=by["ALL"]["none"], untried=by["ALL"]["untried"])
    sys.exit(0)


if __name__ == "__main__":
    main()
