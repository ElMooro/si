"""ops 11209 - live proof of the price spread indicator and the row eyes (Khalid, 2026-12-20 14:21 UTC: "Add another indicator for
price spread and in it add the option for percentage change from a year ago and add its icon to quant. Next to Turns , Quant,
Frequency Add a small visual button just like you have for the other indicators by clicking in or off you can view or hide them").

  1. waits for justhodl-quant-tools 1.2.4 (record_more gains spryoy) and runs it once; reads back record_more.spryoy.
  2. chart.html in a real browser, desktop 1440x900 and phone 390x844: a real press on the Spread icon (SPY D, BTC-USD W, NVDA 1h),
     both views inside the window (Spread, % vs year ago) by pressing their buttons; each row's eye hides and shows its icons,
     and a hidden row stays hidden after a reload.
  3. quant-tools.html lists the price spread row.
Screenshots in SHOT blocks. Changes nothing else.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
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

NAME = "ops_11209_price_spread_and_row_eyes_live"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-quant-tools"
DOC = "data/quant-tools.json"
BASE = "https://justhodl.ai"
PUSHED = datetime(2026, 12, 20, 14, 34, 0, tzinfo=timezone.utc)
PANE = """(id) => { const p = document.querySelector("#oscwrap .osc[data-oid='" + id + "']"); if (!p) return null;
  const v = p.querySelector('.osc-v'), m = [].map.call(p.querySelectorAll('.jhq-sm [data-sprm]'), b => b.getAttribute('data-sprm') + ':' + (b.style.color || ''));
  return {read: v ? v.textContent : '', tip: v ? (v.title || '') : '', modes: m}; }"""
EYES = """() => { function vis(sel){ const b = document.querySelector(sel); return !!(b && b.offsetParent); }
  const S = {q: "#legend .jhfu-qt [data-q='ind:xmom']", t: "#legend .jhfu-t:not(.jhfu-qt) .jhfu-b", f: "#legend .jhfu-f>.jhfu-p .jhfu-b"}, out = {};
  for (const k of ['t', 'q', 'f']) { const e = document.querySelector("#legend .jhfu-eye[data-jhrow='" + k + "']"); out[k] = e ? {eye: e.textContent, title: e.title, shown: vis(S[k]), eye_vis: !!e.offsetParent} : null; }
  return out; }"""
T0 = time.time()


def body(s3, key):
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(90):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 30 && window.JHQuant && window.jhToggleIndicator && document.querySelector('#legend .jhfu-qt'))") is True:
            page.wait_for_timeout(2500)
            return True
        page.wait_for_timeout(1000)
    return False


def read_pane(page, pid, secs=40):
    p = None
    for _ in range(secs):
        p = page.evaluate(PANE, pid)
        if p and p.get("read") and "loading" not in p["read"].lower() and "reading the daily bars" not in p["read"] and "daily bars\u2026" not in p["read"]:
            break
        page.wait_for_timeout(1000)
    return p or {}


with report(NAME) as r:
    import boto3
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    r.section("1. engine")
    ready = False
    while time.time() - T0 < 30 * 60:
        cfg = lam.get_function(FunctionName=FN)["Configuration"]
        at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
        if at > PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
            ready = True
            break
        time.sleep(30)
    if check(ready, "the engine 1.2.4 is deployed"):
        t1 = time.time()
        lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
        doc = None
        while time.time() - t1 < 14 * 60:
            try:
                if s3.head_object(Bucket=BUCKET, Key=DOC)["LastModified"].timestamp() > t1:
                    time.sleep(10)
                    doc = body(s3, DOC)
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(15)
        if check(bool(doc), "the engine wrote %s" % DOC):
            my = (doc.get("record_more") or {}).get("spryoy") or {}
            check(doc.get("version") == "1.2.4" and my.get("verdict") == "risk", "version %s, spryoy record %s" % (doc.get("version"), json.dumps(my)[:600]))

    r.section("2. site")
    live = False
    for _ in range(50):
        try:
            if 'VERSION="1.9.0"' in p8040.get("/jh-chart-quant.js") and '__jhFredUi = "1.5.11"' in p8040.get("/jh-fred-ui.js") \
                    and 'VERSION = "1.2.4"' in p8040.get("/jh-quant-tools.js") and '{id:"xspry"' in p8040.get("/jh-chart-engine.js"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "justhodl.ai serves jh-chart-quant 1.9.0, jh-fred-ui 1.5.11, jh-quant-tools 1.2.4 and the engine with xspry"):
        sys.exit(1)
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True)):
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            page = br.new_context(**kw).new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:200]))
            press = page.tap if phone else page.click
            cases = [("SPY", "1d"), ("BTC-USD", "1w"), ("NVDA", "1h")] if not phone else [("SPY", "1d"), ("BTC-USD", "1w")]
            for sym, tf in cases:
                r.section("%s %s %s: Spread icon, both views" % (name, sym, tf))
                if not check(wait(page, "%s/chart.html?s=%s&tf=%s&nocache=%d" % (BASE, sym, tf, time.time() * 1000)), "%s %s %s loaded" % (name, sym, tf)):
                    continue
                icons = safe_eval(page, "() => [].map.call(document.querySelectorAll('#legend .jhfu-qt [data-q]'), b => b.textContent)") or []
                if sym == "SPY":
                    check(icons[:5] == ["Mom", "MomYoY", "VolYoY", "Spread", "VolT"], "%s: Spread sits right after VolYoY (%s)" % (name, icons[:6]))
                safe_eval(page, "() => window.jhToggleIndicator('xspry', false)")
                try:
                    press("#legend .jhfu-qt [data-q='ind:xspry']", timeout=8000)
                except Exception as e:  # noqa: BLE001
                    check(False, "%s %s: Spread press failed %s" % (name, sym, str(e)[:80]))
                    continue
                got = {}
                for mode in ("level", "yoy", "level"):
                    try:
                        press("#oscwrap .osc[data-oid='xspry'] .jhq-sm [data-sprm='%s']" % mode, timeout=8000)
                    except Exception as e:  # noqa: BLE001
                        check(False, "%s %s %s: %s button press failed %s" % (name, sym, tf, mode, str(e)[:80]))
                        break
                    page.wait_for_timeout(1500)
                    p = read_pane(page, "xspry", 30)
                    got[mode] = p.get("read", "")[:300]
                    lit = [m for m in p.get("modes", []) if "0, 229, 255" in m or "#00e5ff" in m.lower()]
                    r.log("%s %s %s %s: %s | lit %s" % (name, sym, tf, mode, got[mode], lit))
                    want = ("Price spread " if not phone else "Spread ")
                    okm = got[mode].startswith(want) and (("vs a year ago (" in got[mode] or "y/y" in got[mode]) if mode == "yoy" else True) and lit and lit[0].startswith(mode)
                    check(okm, "%s %s %s, view %s: %s" % (name, sym, tf, mode, got[mode][:240]))
                    if mode == "yoy" or (sym == "SPY" and mode == "level"):
                        shots["%s-%s-%s-%s" % (name, sym.lower(), tf, mode)] = page.screenshot(type="jpeg", quality=58)
                safe_eval(page, "() => window.jhToggleIndicator('xspry', false)")
            r.section("%s: row eyes" % name)
            wait(page, "%s/chart.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000))
            e0 = page.evaluate(EYES)
            r.log("eyes at start: %s" % json.dumps(e0))
            check(all(e0.get(k) and e0[k]["shown"] and e0[k]["eye_vis"] for k in ("t", "q", "f")), "%s: an eye sits beside Turns, Quant and Frequency, rows shown" % name)
            res = {}
            for k in ("t", "q", "f"):
                press("#legend .jhfu-eye[data-jhrow='%s']" % k, timeout=8000)
                page.wait_for_timeout(400)
                a = page.evaluate(EYES)[k]
                if k == "q":
                    shots["%s-quant-hidden" % name] = page.screenshot(type="jpeg", quality=58)
                press("#legend .jhfu-eye[data-jhrow='%s']" % k, timeout=8000)
                page.wait_for_timeout(400)
                b = page.evaluate(EYES)[k]
                res[k] = [a["shown"], a["eye_vis"], a["eye"], b["shown"]]
            r.log("%s eyes: %s" % (name, json.dumps(res)))
            check(all(v[0] is False and v[1] and v[3] is True for v in res.values()), "%s: each eye hides its row of icons and shows it again, the eye stays" % name)
            press("#legend .jhfu-eye[data-jhrow='q']", timeout=8000)
            wait(page, "%s/chart.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000))
            q = page.evaluate(EYES)["q"]
            check(q and q["shown"] is False and q["eye_vis"], "%s: a hidden Quant row stays hidden after a reload (%s)" % (name, json.dumps(q)))
            press("#legend .jhfu-eye[data-jhrow='q']", timeout=8000)
            page.wait_for_timeout(400)
            check(page.evaluate(EYES)["q"]["shown"], "%s: and comes back with one press" % name)
            r.kv(**{name.replace("-", "_") + "_page_errors": errs[:6]})
            if not phone:
                r.section("quant-tools.html")
                page.goto("%s/quant-tools.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                page.wait_for_timeout(9000)
                txt = safe_eval(page, "() => document.body.innerText") or ""
                check("Price spread, change on a year" in txt, "quant-tools.html scorecard lists the price spread row")
        br.close()
    for k, v in shots.items():
        r.log("SHOT %s %s" % (k, base64.b64encode(v).decode()))
    r.kv(fails=fails[:30])
    if fails:
        r.fail("%d problems" % len(fails))
