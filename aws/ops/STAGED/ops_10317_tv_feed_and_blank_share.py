"""ops 10317 - READ-ONLY. Khalid, 2026-12-18 14:38 UTC: "Can tradingview feed fills all my blank tickers? How does it work?
I thought my system cant reach tradingview. What percentage of tickers in my system is blank?"

1. justhodl-tv-bars as it stands: how its universe bank was filled (TradingView socket vs Yahoo fallback), when the socket
   last delivered, recent failures, when the stored TradingView session was last changed (date only, never the value).
2. A small live probe of TradingView's chart socket from this runner with the same code and stored session, over a sample of
   the 3,862 watchlist ids still blank (a few per namespace). Reads only; nothing is banked; the held Lambda is not called.
3. Share of the search library (every series in the system) that shows no bars, from a random sample opened the way the chart
   opens it. TradingView-namespace ids are counted but not opened, so no call reaches the held feed or the trigger cap.
"""
from collections import Counter, defaultdict
from pathlib import Path
import gzip
import importlib.util
import json
import random
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-tv-bars" / "source"))
_spec = importlib.util.spec_from_file_location("ops7735", str(ROOT / "aws" / "ops" / "ran" / "ops_7735_blank_watchlist_recount.py"))
R = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(R)
A = R.A
BUCKET = "justhodl-dashboard-live"
TVB_STOP = 15000
TV_NS = __import__("re").compile(r"^[A-Z][A-Z0-9_]*:")

LOAD = r"""async (todo) => {
  const t = (b) => { if (!b) return null; let v = b.time; if (v && typeof v === 'object') return v.year + '-' + String(v.month).padStart(2, '0') + '-' + String(v.day).padStart(2, '0');
    if (typeof v === 'number') return new Date(v * (v < 1e11 ? 1000 : 1)).toISOString().slice(0, 10); return String(v).slice(0, 10); };
  const one = async (id) => { try { const r = await Promise.race([Promise.resolve(window.jhKlines(id, '1d')), new Promise((res) => setTimeout(() => res('__to'), 20000))]);
      if (r === '__to') return [id, -1, null]; const b = Array.isArray(r) ? r : r && (r.bars || r.data || r.d) || null;
      return [id, b ? b.length : 0, b && b.length ? t(b[b.length - 1]) : null]; } catch (e) { return [id, 0, null]; } };
  const out = []; let i = 0; const work = async () => { while (i < todo.length) { const x = todo[i++]; out.push(await one(x)); } };
  await Promise.all([work(), work(), work(), work(), work(), work()]); return out; }"""


def tvbars_called_today():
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
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_10317_tv_feed_and_blank_share") as r:
        try:
            # ---- 1. the bank and the session
            r.section("1. tv-bars universe bank")
            idx = json.loads(s3.get_object(Bucket=BUCKET, Key="data/warm/tv-bars/universe/_index.json")["Body"].read())
            syms = idx.get("symbols") or {}
            fails = idx.get("failures") or {}
            r.log("banked symbols %d, failures listed %d, index updated %s" % (len(syms), len(fails), idx.get("updated_at")))
            fk = Counter()
            fday = Counter()
            for k, v in fails.items():
                e = str(v.get("err") or "")
                fk[e.split(":")[0][:40] if "no bars" not in e else ("no bars, tv:" + ("yes" if "tv:" in e else "no"))] += 1
                fday[str(v.get("at") or "")[:10]] += 1
            r.log("failure kinds: %s" % fk.most_common(10))
            r.log("failures by day (last 15): %s" % sorted(fday.items())[-15:])
            samp = [e for e in fails.values() if "tv:" in str(e.get("err"))][:6]
            r.log("sample TradingView errors: %s" % [str(e.get("err"))[:110] for e in samp])
            src, last_tv, src_month = Counter(), "", Counter()
            keys = [v.get("key") for v in syms.values() if v.get("key")]
            from concurrent.futures import ThreadPoolExecutor

            def head(key):
                try:
                    d = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()))
                    return d.get("source") or "", d.get("as_of") or "", d.get("last_date") or ""
                except Exception:  # noqa: BLE001
                    return "unreadable", "", ""
            with ThreadPoolExecutor(32) as ex:
                for s, asof, last in ex.map(head, keys):
                    kind = "tradingview" if s.startswith("tradingview") else ("yahoo" if s.startswith("yahoo") else s[:30])
                    src[kind] += 1
                    src_month[(kind, asof[:7])] += 1
                    if kind == "tradingview" and asof > last_tv:
                        last_tv = asof
            r.log("bank sources: %s" % src.most_common())
            r.log("written by source and month: %s" % sorted(src_month.items()))
            r.log("newest bank written from the TradingView socket: %s" % (last_tv or "none"))
            ssm = boto3.client("ssm", region_name="us-east-1")
            for name in ("/justhodl/tradingview/sessionid", "/justhodl/tradingview/sessionid_sign", "/justhodl/tradingview/auth_token"):
                try:
                    p = ssm.describe_parameters(ParameterFilters=[{"Key": "Name", "Values": [name]}])["Parameters"]
                    r.log("%s: %s" % (name, ("last changed %s" % p[0]["LastModifiedDate"].isoformat()[:19]) if p else "missing"))
                except Exception as e:  # noqa: BLE001
                    r.log("%s: unreadable (%s)" % (name, type(e).__name__))
            r.kv(banked=len(syms), bank_from_tradingview=src.get("tradingview", 0), bank_from_yahoo=src.get("yahoo", 0), newest_tv_bank=last_tv or "none")

            # ---- 2. live socket probe over a sample of the blank watchlist ids
            r.section("2. live TradingView socket probe (sample of the blank watchlist ids)")
            blank = json.loads((ROOT / "aws" / "ops" / "STAGED" / "ops_10317_blank_watchlist_ids.json").read_text())
            plain = [i for i in blank if TV_NS.match(i) and not any(c in i for c in "/*+()") and not i.startswith("1-")]
            byns = defaultdict(list)
            for i in plain:
                byns[i.split(":")[0]].append(i)
            r.log("blank ids %d, plain EXCHANGE:SYMBOL %d, spreads/other %d" % (len(blank), len(plain), len(blank) - len(plain)))
            random.seed(10317)
            sample = ["TVC:DXY", "NASDAQ:AAPL"]
            for k in sorted(byns, key=lambda x: -len(byns[x]))[:16]:
                sample += random.sample(byns[k], min(4, len(byns[k])))
            import lambda_function as TVB  # noqa: E402  the engine's own socket code
            token, cookie = TVB._session()
            r.log("stored session present: %s" % bool(cookie))
            live = {}
            for sym in sample:
                t0 = time.time()
                try:
                    rows = TVB.pull(sym, token, cookie, countback=300, budget=12) if cookie else []
                    live[sym] = ("bars", len(rows), time.strftime("%Y-%m-%d", time.gmtime(rows[-1][0])) if rows else None)
                except Exception as e:  # noqa: BLE001
                    live[sym] = ("error", type(e).__name__, str(e)[:90])
                r.log("%-28s %s  (%.1fs)" % (sym, live[sym], time.time() - t0))
                time.sleep(1.0)
            ok_ns = Counter()
            tot_ns = Counter()
            for sym, v in live.items():
                if sym in ("TVC:DXY", "NASDAQ:AAPL"):
                    continue
                n = sym.split(":")[0]
                tot_ns[n] += 1
                ok_ns[n] += 1 if v[0] == "bars" and v[1] else 0
            est = sum(len(byns[n]) * ok_ns[n] / tot_ns[n] for n in tot_ns)
            covered = sum(len(byns[n]) for n in tot_ns)
            r.log("bars by namespace in the sample: %s" % {n: "%d/%d" % (ok_ns[n], tot_ns[n]) for n in tot_ns})
            r.kv(probe_symbols=len(sample), probe_with_bars=sum(1 for v in live.values() if v[0] == "bars" and v[1]),
                 controls_ok=all(live.get(c, ("",))[0] == "bars" and live[c][1] for c in ("TVC:DXY", "NASDAQ:AAPL")),
                 est_fill_of_sampled_namespaces=round(est), ids_in_sampled_namespaces=covered)

            # ---- 3. the whole library: random sample opened the way the chart opens it
            r.section("3. every series in the system: random sample")
            man = json.loads(s3.get_object(Bucket=BUCKET, Key="data/search-lib/manifest.json")["Body"].read())
            ndocs, chunk, base = int(man["docs"]), int(man["chunk"]), man["base"]
            r.log("library %s: %d docs, categories %s" % (man.get("gen"), ndocs, [(c["id"], c["n"]) for c in man.get("categories") or []]))
            random.seed(1731718)
            picks = sorted(random.sample(range(ndocs), 700))
            rows, cache = [], {}
            for p in picks:
                c = p // chunk
                if c not in cache:
                    cache[c] = json.loads(s3.get_object(Bucket=BUCKET, Key="%sd/%d.json" % (base, c))["Body"].read())
                d = cache[c]
                rows.append(d["r"][p - d["b"]])
            ids = [x[0] for x in rows]
            cat = {x[0]: x[2] for x in rows}
            tvs = [i for i in ids if TV_NS.match(str(i))]
            todo = [i for i in ids if i not in tvs]
            r.log("sample %d: TradingView-namespace ids %d (counted, not opened), others %d" % (len(ids), len(tvs), len(todo)))
            res = {}
            errors = []
            sp = A.ensure_playwright(r.log)
            with sp() as pw:
                br = A.launch(pw, r.log)
                page = br.new_page(viewport={"width": 1440, "height": 900})
                page.on("pageerror", lambda e: errors.append(str(e)[:200]))
                page.goto("%s/chart.html?nocache=%d" % (R.BASE, int(time.time())), wait_until="domcontentloaded", timeout=120000)
                for _ in range(90):
                    if page.evaluate("() => typeof window.jhKlines === 'function'"):
                        break
                    page.wait_for_timeout(1000)
                page.wait_for_timeout(5000)
                for k in range(0, len(todo), 48):
                    n_tv = tvbars_called_today()
                    if n_tv is not None and n_tv > TVB_STOP:
                        r.warn("tv-bars calls today %d over %d: stopped" % (n_tv, TVB_STOP))
                        break
                    for i, n, last in page.evaluate(LOAD, todo[k:k + 48]):
                        res[i] = (n, last)
                    time.sleep(3)
                br.close()
            shown = [i for i, v in res.items() if v[0] and v[0] > 0]
            blank_s = [i for i, v in res.items() if not (v[0] and v[0] > 0)]
            bycat = defaultdict(Counter)
            for i, v in res.items():
                bycat[cat.get(i)]["bars" if v[0] and v[0] > 0 else "blank"] += 1
            r.log("by category: %s" % {k: dict(v) for k, v in bycat.items()})
            r.log("blank sample ids: %s" % blank_s[:40])
            r.log("page errors %d %s" % (len(errors), errors[:3]))
            r.kv(lib_docs=ndocs, lib_sample=len(ids), lib_tv_ids=len(tvs), lib_opened=len(res), lib_with_bars=len(shown), lib_blank=len(blank_s),
                 lib_blank_pct=round(100.0 * len(blank_s) / max(1, len(res)), 1), tvbars_today=tvbars_called_today())
            r.ok("read-only: tv feed state, live socket sample, library blank share")
        except SystemExit:
            raise
        except Exception as e:  # noqa: BLE001
            r.fail("%s: %s" % (type(e).__name__, e))
            sys.exit(1)
    sys.exit(0)


if __name__ == "__main__":
    main()
