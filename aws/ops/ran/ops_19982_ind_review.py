"""ops 19982 - proof of the indicator review (Khalid 2027-01-01 17:00 UTC "review all the indicators and see if you can improve any . If any need
added also add"): corrected formulas, the five new windows, on-chain windows on Coin Metrics, dividends in the total return, lengths and sources
that work, each indicator's record. Before and after at a desktop, then a phone. While the site is older the repository's files (or the trial
branch's) are served inside this browser; once live nothing is replaced. Nothing is saved."""
from pathlib import Path
import base64
import importlib.util
import json
import re
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
from ops_report import report  # noqa: E402
import door_browser as DOOR  # noqa: E402
from sealed_report import seal  # noqa: E402

CERT = """-----BEGIN CERTIFICATE-----
MIIEITCCAomgAwIBAgIUcorMC/6YRs3bWqGRGUxZjjK61SowDQYJKoZIhvcNAQEL
BQAwIDEeMBwGA1UEAwwVb3BzLXNlYWxlZC1pbmQtcmV2aWV3MB4XDTI3MDEwMTE3
MjU1N1oXDTI3MDIxMDE3MjU1N1owIDEeMBwGA1UEAwwVb3BzLXNlYWxlZC1pbmQt
cmV2aWV3MIIBojANBgkqhkiG9w0BAQEFAAOCAY8AMIIBigKCAYEAoj8gHqmy1OSr
K62vL8ALdatap+7ReIEvZTY+oveUhLLvRC73+nxjVCKjMi8JjjabiCHAxAjV12CZ
YpHNCiInZDxTa4sz3nvbPg+B4rKErAk0qVVE6wU2qp7Mtq9zeZunM76f1SW1U0XL
8aIMgNfHb9LkvYqEKvorBhy5y9pzQ1lf+it8z+a21S99pwxJw2bO/o0uXTbqqnbK
ObEaXG1SI6d2oGkBrBd0wkQwcUenfAxP7q49axFU59CUd0ltFQim7nDbgHaD2LEN
sEZaSl02WG2T1EQYX/HnkKjFRH0wT/rsyBFOs8TFntrjs9dP2BYkiB1u5rc43D1/
s+XBiqNAPNXa0JSzPAowJH9UuYXlHJhYiT63O3+oGNrwqpJlvsapINAlgx3e2oWq
BPW7WCeEpa1Uk80iwvBTkDQl3A7OIAmqLAU3kxEsWPtpqOVbjfDDTml3odeW6UNA
1JpOa912u0ivaA3ZurRdqRhmZvE0RscwkPjFbnLu5dc5BEGKvjrHAgMBAAGjUzBR
MB0GA1UdDgQWBBShjRtka5xUMeCK26zb+gXf4tkl1jAfBgNVHSMEGDAWgBShjRtk
a5xUMeCK26zb+gXf4tkl1jAPBgNVHRMBAf8EBTADAQH/MA0GCSqGSIb3DQEBCwUA
A4IBgQAisWNveoU11Q0EKtORytb/M45YIf6fiZ+A1qmrvGRUHWXTM3T9mQ47JDMU
aQ2OoR0jsN2jwP5oHDRjF8QxzctiNFB6LALsFqI/0GZHFAEvdIxloB9p7WHD26Nc
ksFl3qx7UJA9esA/TgapYi+U7KFdNQSMZwrpdURRqBRT4epS+BlXj2LHZ03eqvh0
Hf2/lKEbPojPymDinHB9eOF7+cXSAErgkNlswggH+Qe+A85SQH2kYCsGTPi9v62H
AGml8PGckYH7rW8S4VW07TcDbH4Iq3PruIQVbX/4ShA2ZLz9tXJzWafHz5V/jC2C
nntUuGHJxUwaVFc5sh5WpSL9fAiraAWoTKefSd78ebciWitChFZBgv9HtrBKo70l
tz6nA3fLeJLcPqM1KSBBcJRRAfYad8oN+MSjc4m3p+D3AzaJA3dWBMxFMotacJD4
lvvXBwoAd+Khx8/aqc2fghrwYPzOPGLLMU21tIWBfj0eeTG7tz8LnWzthyZTIrLG
xv++rP4=
-----END CERTIFICATE-----
"""
_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
exec(compile(open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0], _s.origin, "exec"), p8040.__dict__)
LAB = "claude/ind-review-lab"
FILES = ["jh-chart-labels.js", "jh-chart-engine.js", "jh-chart-more.js", "jh-chart-ind-record.js", "jh-fred-ui.js", "jh-chart-dock-plus.js", "jh-chart-ai-desk.js", "jh-chart-structure.js", "jh-chart-distribution.js"]
READY = "() => !!((window.lastBars||[]).length > 60 && window.jhToggleIndicator && window.INDS && window.OSC && window.JHIndYoY && window.JHIndYoY.patched())"
ONLY = "(p) => { OSC.forEach(o => { if (o.externalPane !== true) o.on = 0; }); p.forEach(i => { const o = OSC.find(x => x.id === i); if (o) { o.on = 1; o.hide = false; } }); const t = performance.now(); window.paint(window.lastBars); return Math.round(performance.now() - t); }"
OVER = """() => { const h = document.getElementById('host'), b = h.getBoundingClientRect(), st = document.getElementById('stage').getBoundingClientRect(), R = window.JHLabels.charts().find(x => x.el === h), ts = R.c.timeScale(), n = window.lastBars.length, xs = [];
  for (let i = 1; i <= 12; i++) { const x = ts.timeToCoordinate(window.lastBars[n - i].time); if (x != null) xs.push(x); } const x0 = Math.min(...xs) + b.left, x1 = Math.max(...xs) + b.left, out = [];
  for (let x = x0; x <= x1; x += 6) for (let y = b.top + 4; y < b.bottom - 30; y += 6) { const e = document.elementsFromPoint(x, y).find(e => e.matches('button,.leg-row,.leg-sym,.jhkey,.jhkey *,#ohlc')); if (e && !out.includes(e.id || e.className || e.textContent)) out.push(String(e.id || e.className || e.textContent).slice(0, 40)); }
  const k = document.querySelector('.jhkey-m'), kb = k && k.getBoundingClientRect(); return {over: out.length ? out : 0, bars: [Math.round(x0), Math.round(x1)], row: kb && kb.height ? [Math.round(kb.top), Math.round(kb.bottom), Math.round(st.top)] : null, names: k ? k.innerText.slice(0, 120) : ''}; }"""
WIN = """(ids) => ids.map(i => { const o = document.querySelector(".osc[data-oid='" + i + "']"); if (!o) return {i, none: 1}; const R = window.JHLabels && window.JHLabels.charts().find(x => x.el === o.querySelector('.osc-host')), v = o.querySelector('.osc-v');
  const M = R ? R.series.filter(E => E.s.data && E.s.data().filter(p => p.value != null).length > 20) : [], D = M.length ? M[M.length - 1].s.data().filter(p => p.value != null) : [], D0 = M.map(E => { const d = E.s.data().filter(p => p.value != null); return [E.name || '', d.length, d[d.length - 1].time, +d[d.length - 1].value.toPrecision(6)]; });
  const B = window.lastBars, lt = B[B.length - 1].time, H = window.JHLabels && window.JHLabels.charts().find(x => x.el.id === 'host'); let off = null; try { const a = H.c.timeScale().timeToCoordinate(lt), b = R.c.timeScale().timeToCoordinate(lt); off = b == null ? 'no such date' : Math.round(b - a); } catch (e) { off = 'n/a'; }
  return {i, off, lines: D0, words: v ? v.textContent.slice(0, 200) : ''}; })"""

with report("ops_19982_ind_review") as r:
    fails, shots = [], {}

    def check(ok, what):
        r.log(("PASS " if ok else "FAIL ") + str(what)[:1200])
        if not ok:
            fails.append(str(what)[:200])
        return ok

    def plain(t):
        return re.sub(r"#[0-9a-fA-F]{3,8}\b|rgba?\([^)]*\)", "#", re.sub(r"\?v=[\w.]+", "", t))

    def live(f):
        try:
            return plain(p8040.get("/%s?n=%d" % (f, time.time())))
        except Exception:  # noqa: BLE001
            return ""
    subprocess.run(["git", "fetch", "-q", "--depth=1", "origin", "+refs/heads/%s:refs/remotes/origin/%s" % (LAB, LAB)], cwd=ROOT, capture_output=True)
    lab = subprocess.run(["git", "rev-parse", "-q", "--verify", "origin/" + LAB], cwd=ROOT, capture_output=True).returncode == 0
    ours = {f: subprocess.run(["git", "show", "origin/%s:%s" % (LAB, f)], cwd=ROOT, capture_output=True, check=True).stdout.decode() if lab else (ROOT / f).read_text() for f in FILES}
    late = [f for f in FILES if live(f) != plain(ours[f])]
    r.kv(mode="early" if late else "live", not_live_yet=", ".join(late), trial_branch=lab)

    def own(route):
        f = route.request.url.split("?")[0].rsplit("/", 1)[-1]
        return route.fulfill(status=200, content_type="application/javascript", body=ours[f]) if f in late else route.fallback()
    with p8040.ensure_playwright(r.log)() as pw:
        br = p8040.launch(pw, r.log)
        ph = {"is_mobile": True, "has_touch": True, "device_scale_factor": 2, "viewport": {"width": 390, "height": 844}}
        dk = {"viewport": {"width": 1440, "height": 1000}}

        def opened(kw, sym, tf, new, errs):
            ctx = br.new_context(**kw)
            ctx.add_cookies([DOOR.cookie()])
            ctx.route("**/*", DOOR.as_the_app())
            if new and late:
                ctx.route("**/*.js*", own)
            page = ctx.new_page()
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            page.goto("https://justhodl.ai/chart.html?s=%s&tf=%s" % (sym, tf), wait_until="domcontentloaded", timeout=90000)
            for _ in range(50):
                if p8040.safe_eval(page, READY) is True:
                    break
                page.wait_for_timeout(1500)
            page.wait_for_timeout(3500)
            return ctx, page

        def see(page, ids, wait=2500):
            ms = page.evaluate(ONLY, ids)
            page.wait_for_timeout(wait)
            return ms, {q["i"]: q for q in page.evaluate(WIN, ids)}

        def shot(page, k, el=None):
            if el:
                page.evaluate("(q) => { const e = document.querySelector(q); if (e) e.scrollIntoView({block: 'center'}); }", el)
                page.wait_for_timeout(500)
            shots[k] = page.screenshot(type="jpeg", quality=82)
        NEW5 = ["xstr", "xsmi", "xrvix", "xyz", "xcta"]
        try:
            if late:
                errs = []
                ctx, page = opened(dk, "%5EGSPC", "1d", False, errs)
                _, w = see(page, ["uo", "adx", "atr"])
                r.log("before: %s" % json.dumps(w)[:1500])
                shot(page, "before-uo", ".osc[data-oid='uo']")
                ctx.close()
            errs = []
            ctx, page = opened(dk, "%5EGSPC", "1d", True, errs)
            _, w = see(page, ["uo", "adx", "atr"])
            r.log("after: %s" % json.dumps(w)[:1500])
            shot(page, "after-uo", ".osc[data-oid='uo']")
            uo = w["uo"]["lines"]
            check(any(15 < q[3] < 85 for q in uo), "Ultimate Oscillator reads between 15 and 85: %s" % uo[:1])
            for part in (NEW5[:3], NEW5[3:]):
                _, w = see(page, part, 4500)
                for i in part:
                    check(w[i].get("lines") and max(q[1] for q in w[i]["lines"]) > 5000 and "loading" not in w[i]["words"], "S&P 500 %s: %s, %s" % (i, w[i].get("words"), w[i].get("lines")))
                shot(page, "new-" + part[0], ".osc[data-oid='%s']" % part[1])
            ids = page.evaluate("() => OSC.filter(o => o.externalPane !== true).map(o => o.id)")
            quiet, slow, shifted = [], [], []
            for a in range(0, len(ids), 6):
                ms, w = see(page, ids[a:a + 6], 1200)
                quiet += ["%s: %s" % (i, q.get("words", "no window")) for i, q in w.items() if not q.get("lines")]
                shifted += ["%s %s" % (i, q.get("off")) for i, q in w.items() if (not isinstance(q.get("off"), int) or abs(q["off"]) > 12) and "loading" not in q.get("words", "") and not q.get("words", "").startswith("GSPC is not")]
                if ms > 1500:
                    slow.append("%s %dms" % (",".join(ids[a:a + 6]), ms))
            r.log("windows of the S&P 500 chart without a line (%d looked at): %s" % (len(ids), " | ".join(quiet)[:3000]))
            r.log("slow: %s" % (slow or "none"))
            check(not shifted, "every window stands on the dates of the price chart: %d of %d do not: %s" % (len(shifted), len(ids), " | ".join(shifted)[:2500]))
            inds = page.evaluate("() => INDS.map(i => i.id)")
            bad = []
            for i in inds:
                e = page.evaluate("(i) => { try { INDS.forEach(x => { x.on = x.id === i ? 1 : 0; }); window.paint(window.lastBars); return ''; } catch (e) { return String(e).slice(0, 120); } }", i)
                page.wait_for_timeout(120)
                if e:
                    bad.append(i + " " + e)
            check(not bad, "%d studies on the price chart paint without an error %s" % (len(inds), bad[:5]))
            page.evaluate("() => { INDS.forEach(x => { x.on = ['ich', 'sar', 'st', 'vwapb'].includes(x.id) ? 1 : 0; }); window.paint(window.lastBars); }")
            see(page, [])
            over = page.evaluate(OVER)
            check(over and not over["over"] and over["row"] and over["row"][1] <= over["row"][2] + 1, "price chart: nothing over the newest 12 bars, its names stand over the chart: %s" % over)
            shot(page, "price-chart")
            page.set_viewport_size({"width": 1366, "height": 768})
            for k, on in (("pats", ["pats", "pat"]), ("levels", ["resarea", "sweep", "eqh", "oblock"]), ("ranges", ["xrng", "sr", "fvg"])):
                page.evaluate("(on) => { INDS.forEach(x => { x.on = on.includes(x.id) ? 1 : 0; }); window.paint(window.lastBars); }", on)
                page.wait_for_timeout(2200)
                shot(page, "ov-" + k)
            page.set_viewport_size(dk["viewport"])
            # settings: a source that works, a length that is read
            q = page.evaluate("""async () => { INDS.forEach(x => { x.on = x.id === 'sma50' ? 1 : 0; }); window.paint(window.lastBars); const it = INDS.find(x => x.id === 'sma50'), val = () => { const R = window.JHLabels.charts().find(x => x.el.id === 'host'), E = R.series.filter(E => E.s.data && E.s.data().length > 900 && E.s.seriesType() === 'Line'); return E.length ? E[E.length - 1].last : null; };
              const a = val(); window.jhInduxSet(it, false, {}); await new Promise(f => setTimeout(f, 300)); const s = document.getElementById('ssrc'); if (!s) return ['no source']; s.value = 'hl2'; s.dispatchEvent(new Event('change')); document.getElementById('setok').click(); await new Promise(f => setTimeout(f, 600)); const b = val(), src = it.src;
              window.jhInduxSet(OSC.find(x => x.id === 'atr'), true, {}); await new Promise(f => setTimeout(f, 300)); const hid = getComputedStyle(document.getElementById('ssrc').closest('.srow')).display, len = document.getElementById('sp').value; document.getElementById('setc').click(); return [a, b, src, hid, len]; }""")
            check(len(q) == 5 and q[0] and q[1] and q[0] != q[1] and q[2] == "hl2" and q[3] == "none" and q[4] == "14", "settings: the 50-day on closes and on middles differ, ATR shows its 14 and no source: %s" % q)
            page.evaluate("() => { INDS.forEach(x => { x.on = 0; }); window.paint(window.lastBars); window.jhInduxOpen(); }")
            page.wait_for_timeout(700)
            n = page.evaluate("() => [document.querySelectorAll('#indlist .jhrec').length, [...new Set([...document.querySelectorAll('#indlist .jhrec')].map(e => e.textContent))].join()]")
            page.evaluate("() => { const b = document.querySelector('#inddlg [data-tab=osc]'); if (b) b.click(); }")
            page.wait_for_timeout(500)
            m = page.evaluate("() => [document.querySelectorAll('#indlist .jhrec').length, [...new Set([...document.querySelectorAll('#indlist .jhrec')].map(e => e.textContent))].join()]")
            check(n[0] > 15 and m[0] > 25, "the list carries a chip per scored study: %s %s" % (n, m))
            shot(page, "list")
            page.evaluate("() => window.jhInduxHelp('stoch')")
            page.wait_for_timeout(500)
            t = page.evaluate("() => { const p = document.querySelector('#indhelp [data-jhrec]'); return p ? p.textContent : ''; }")
            check("1996-2010" in t, "the question mark holds the record: %s" % t[:200])
            shot(page, "help")
            check(not errs, "desktop S&P 500: no script errors %s" % errs[:3])
            ctx.close()
            errs = []
            ctx, page = opened(dk, "NVDA", "1d", True, errs)
            _, w = see(page, ["tra", "gseas", "hv"], 6000)
            tr = w["tra"]["lines"]
            check(len(tr) >= 2 and len({q[3] for q in tr}) > 1 and " dividends, " in w["tra"]["words"], "NVDA total return with its dividends differs from the price: %s %s" % (w["tra"]["words"], tr))
            check(bool(w["gseas"]["lines"]), "NVDA season window: %s" % w["gseas"]["words"])
            shot(page, "tra", ".osc[data-oid='tra']")
            check(not errs, "NVDA: no script errors %s" % errs[:3])
            ctx.close()
            errs = []
            ctx, page = opened(dk, "BTC-USD", "1d", True, errs)
            cq = page.evaluate("() => OSC.filter(o => /^cq_/.test(o.id)).map(o => o.id)")
            free, old = [], []
            for a in range(0, len(cq), 6):
                _, w = see(page, cq[a:a + 6], 3500 if a == 0 else 2200)
                for i, z in w.items():
                    d = z["lines"][0] if z.get("lines") else None
                    (free if "free, daily" in z.get("words", "") else old).append("%s %s" % (i[3:], (time.strftime("%Y-%m-%d", time.gmtime(d[2])) + " n%d" % d[1]) if d else z.get("words")))
            r.log("on free data (%d): %s" % (len(free), " | ".join(free)))
            r.log("still the old history (%d): %s" % (len(old), " | ".join(old)))
            check(not [i for i, z in see(page, ["cq_btc_mvrv", "cq_eth_mvrv"], 2500)[1].items() if not isinstance(z.get("off"), int) or abs(z["off"]) > 4], "on-chain windows stand on the chart's dates")
            check(len(free) >= 30, "%d on-chain windows are current again" % len(free))
            q = page.evaluate("""async () => { const out = {}; for (const k of window.JHMore.onchainKeys.flatMap(k => ['btc_' + k, 'eth_' + k]).concat(window.JHMore.libKeys || [])) { try { const n = await window.JHMore.onchain(k), o = await window.JHChartCatalog.klines('CQ:' + k); if (!n || !o || !o.d || o.d.length < 50) continue; const m = new Map(n.pts.map(p => [new Date(p.time * 1000).toISOString().slice(0, 10), p.value])), f = o.d.map(b => [b.close, m.get(new Date(b.time * 1000).toISOString().slice(0, 10))]).filter(x => x[1] != null && x[0]); const g = f.map(x => x[1] / x[0]).sort((a, b) => a - b); if (g.length > 30) out[k] = [g.length, +g[g.length >> 1].toPrecision(4), +g[Math.floor(g.length * .1)].toPrecision(4), +g[Math.floor(g.length * .9)].toPrecision(4)]; } catch (e) { out[k] = String(e).slice(0, 60); } } return out; }""")
            r.log("new over old on the same days (days, middle, lowest and highest tenth): %s" % json.dumps(q))
            see(page, ["cq_btc_mvrv", "cq_btc_exchange_netflow"], 2500)
            shot(page, "onchain", ".osc[data-oid='cq_btc_mvrv']")
            check(not errs, "Bitcoin: no script errors %s" % errs[:3])
            ctx.close()
            errs = []
            ctx, page = opened(dk, "EURUSD=X", "1d", True, errs)
            _, w = see(page, ["mfi", "cmf", "obv", "xyz", "xcta"], 4500)
            check("volume" in w["mfi"]["words"] and "volume" in w["cmf"]["words"], "a currency says it has no volume: %s" % {k: v["words"] for k, v in w.items()})
            check(not errs, "EURUSD: no script errors %s" % errs[:3])
            ctx.close()
            errs = []
            ctx, page = opened(ph, "NVDA", "1d", True, errs)
            _, w = see(page, ["xstr", "uo"], 5000)
            check(bool(w["xstr"]["lines"]) and bool(w["uo"]["lines"]), "phone: %s" % {k: v["words"] for k, v in w.items()})
            page.evaluate("document.documentElement.scrollTop = 0")
            page.wait_for_timeout(600)
            over = page.evaluate(OVER)
            check(over and not over["over"], "phone: nothing of the page lies over the newest 12 bars of the price chart: %s" % over)
            shot(page, "phone-top")
            shot(page, "phone", ".osc[data-oid='xstr']")
            check(not errs, "phone: no script errors %s" % errs[:3])
            ctx.close()
            errs = []
            ctx, page = opened(dk, "NVDA", "5m", True, errs)
            _, w = see(page, ["hv", "atr", "htrsi"], 2500)
            page.evaluate("() => { INDS.forEach(x => { x.on = ['vwap', 'vwapb', 'piv'].includes(x.id) ? 1 : 0; }); window.paint(window.lastBars); }")
            page.wait_for_timeout(1200)
            r.log("5 minutes: %s" % {k: v["words"] for k, v in w.items()})
            shot(page, "five-minutes")
            check(not errs, "5 minutes: no script errors %s" % errs[:3])
            ctx.close()
            for f in ("chart-pro.html", "chart-macro.html"):
                bare = "jh-chart-labels.js" not in live(f)
                ctx = br.new_context(**dk)
                ctx.add_cookies([DOOR.cookie()])
                ctx.route("**/*", DOOR.as_the_app())
                if bare or late:
                    ctx.route("**/*.js*", own)
                if bare:
                    r.log("%s: trial, the tag is put in here" % f)
                    txt = p8040.get("/" + f)
                    txt = txt if isinstance(txt, str) else txt.decode()
                    k = txt.find("lightweight-charts.standalone.production.js")
                    k = txt.find("</script>", k) + 9
                    txt = txt[:k] + '<script src="/jh-chart-labels.js"></script>' + txt[k:]
                    ctx.route(re.compile(r"justhodl\.ai/" + f), (lambda body: lambda route: route.fulfill(status=200, content_type="text/html", body=body))(txt))
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e: errs.append(str(e)[:160]))
                page.goto("https://justhodl.ai/%s?s=SPY" % f, wait_until="domcontentloaded", timeout=90000)
                page.wait_for_timeout(16000)
                q = page.evaluate("() => { const L = window.JHLabels; if (!L) return null; let inside = 0, n = 0; L.charts().forEach(R => R.series.forEach(E => { n++; if ((E.raw.options.call(E.s) || {}).title) inside++; })); return {charts: L.charts().length, series: n, inside, keys: [...document.querySelectorAll('.jhkey')].map(e => e.innerText.slice(0, 120))}; }")
                check(bool(q) and q["charts"] >= 1 and q["inside"] == 0, "%s: no name inside a plot: %s %s" % (f, q, errs[:2]))
                shot(page, f.split(".")[0])
                ctx.close()
        except Exception as e:  # noqa: BLE001
            check(False, "stopped: %s" % str(e)[:500])
        try:
            br.close()
        except Exception as e:  # noqa: BLE001
            r.log("closing: %s" % str(e)[:100])
    sealed = seal(json.dumps({"shots": {k: base64.b64encode(v).decode() for k, v in shots.items()}}), CERT)
    r.lines.append("<!-- SEALED")
    r.lines.append(sealed if isinstance(sealed, str) else sealed.decode())
    r.lines.append("SEALED-END -->")
    r.kv(problems=len(fails), pictures=len(shots))
    if fails:
        r.fail("; ".join(fails[:8]))
        sys.exit(1)
    r.ok("the review holds in the browser")
