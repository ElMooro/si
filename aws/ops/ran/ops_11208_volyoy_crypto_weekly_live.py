"""ops 11208 - live proof that VolYoY reads volume on crypto and weekly charts (Khalid, 2026-12-19 16:57 UTC: Windows app photo of
BTC-USD weekly where the VolYoY window said "no trading volume for this symbol" while the chart's own volume pane showed 165.44B).

jh-chart-quant 1.7.1 counts volume from the first bar that has it (BTC's prices start years before its volume). In a real browser,
desktop 1440x900 and phone 390x844, for BTC-USD W, BTC-USD D, BTC-USD 1h, ETH-USD W, SPY W and SPY M: how many bars, where volume
starts, and the VolYoY readout. Screenshots in SHOT blocks. Changes nothing.
"""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval

NAME = "ops_11208_volyoy_crypto_weekly_live"
BASE = "https://justhodl.ai"
CASES = [("BTC-USD", "1w"), ("BTC-USD", "1d"), ("BTC-USD", "1h"), ("ETH-USD", "1w"), ("SPY", "1w"), ("SPY", "1M")]
INFO = """() => { const b = window.lastBars || []; let f = -1, n = 0; for (let i = 0; i < b.length; i++) if (b[i].volume > 0) { if (f < 0) f = i; n++; }
  const d = (t) => new Date((typeof t === 'number' ? t : Date.parse(t) / 1000) * 1000).toISOString().slice(0, 10);
  return {bars: b.length, first: b.length ? d(b[0].time) : null, vol_from: f >= 0 ? d(b[f].time) : null, with_vol: n}; }"""
PANE = """(id) => { const p = document.querySelector("#oscwrap .osc[data-oid='" + id + "']"); if (!p) return null;
  const v = p.querySelector('.osc-v'); return {read: v ? v.textContent : '', canvas: p.querySelectorAll('canvas').length}; }"""


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(90):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 30 && window.JHQuant && window.jhToggleIndicator && document.querySelector('#legend .jhfu-qt'))") is True:
            page.wait_for_timeout(2500)
            return True
        page.wait_for_timeout(1000)
    return False


with report(NAME) as r:
    fails, shots, rows = [], {}, []

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    live = False
    for _ in range(50):
        try:
            if 'VERSION="1.7.1"' in p8040.get("/jh-chart-quant.js"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "justhodl.ai serves jh-chart-quant 1.7.1"):
        sys.exit(1)
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True)):
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            page = br.new_context(**kw).new_page()
            for sym, tf in (CASES if not phone else CASES[:1] + CASES[3:4]):
                r.section("%s %s %s" % (name, sym, tf))
                if not check(wait(page, "%s/chart.html?s=%s&tf=%s&nocache=%d" % (BASE, sym, tf, time.time() * 1000)), "%s %s %s loaded" % (name, sym, tf)):
                    continue
                info = page.evaluate(INFO)
                try:
                    (page.tap if phone else page.click)("#legend .jhfu-qt [data-q='ind:xvoly']", timeout=8000)
                except Exception as e:  # noqa: BLE001
                    check(False, "%s %s %s: VolYoY press failed %s" % (name, sym, tf, str(e)[:80]))
                    continue
                p = None
                for _ in range(40):
                    p = page.evaluate(PANE, "xvoly")
                    if p and p.get("read") and "loading" not in p["read"].lower() and "reading the daily bars" not in p["read"] and "daily bars\u2026" not in p["read"]:
                        break
                    page.wait_for_timeout(1000)
                rd = (p or {}).get("read", "")
                rows.append([name, sym, tf, info, rd[:400]])
                r.log("%s %s %s: %s | %s" % (name, sym, tf, json.dumps(info), rd[:400]))
                check(rd.startswith("Volume ") or rd.startswith("Vol "), "%s %s %s: VolYoY reads %s" % (name, sym, tf, rd[:300]))
                if sym == "BTC-USD" and tf in ("1w", "1h") or phone:
                    page.wait_for_timeout(1500)
                    shots["%s-%s-%s" % (name, sym.lower(), tf)] = page.screenshot(type="jpeg", quality=58)
                safe_eval(page, "() => window.jhToggleIndicator('xvoly', false)")
        br.close()
    r.kv(rows=json.dumps(rows)[:6000])
    for k, v in shots.items():
        r.log("SHOT %s %s" % (k, base64.b64encode(v).decode()))
    r.kv(fails=fails[:30])
    if fails:
        r.fail("%d problems" % len(fails))
