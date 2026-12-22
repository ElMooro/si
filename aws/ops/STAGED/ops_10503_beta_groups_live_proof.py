"""ops 10503 - Beta vs leaders per market, live proof (Khalid, 2026-12-22: "make sure you are comparing the real betas to
the leaders for ex in crypto you will be comparing bitcoin and ethereum to altcoins").

  1. runs justhodl-beta-leaders 2.0.0's code once more on the runner with the lists read again (gold and silver miners
     listed in New York from any home country), and reports the Lambda's deploy state (the daily run takes over there).
  2. waits until justhodl.ai serves jh-chart-betalead.js 2.0.0.
  3. chart.html in a real browser: desktop 1440 on Bitcoin, Solana (an altcoin), the S&P 500, NVIDIA and GLD; the pane must
     name the right market (Crypto, Crypto, US market, Chips, Gold), draw two lines with the gap, carry both records on
     hover; NVIDIA also in the YoY, Lines and Rank views. Phone 390 on Bitcoin and NVIDIA. Screenshots in SHOT blocks.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import importlib.util
import json
import os
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-beta-leaders" / "source"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval

NAME = "ops_10503_beta_groups_live_proof"
BASE = "https://justhodl.ai"
FN = "justhodl-beta-leaders"
os.environ.setdefault("S3_BUCKET", "justhodl-dashboard-live")
T0 = time.time()
PANE = """() => { const p = document.querySelector(".osc[data-oid='xbeta']"); if (!p) return null;
  const h = p.querySelector('.osc-host'), v = p.querySelector('.osc-v');
  return {read: v ? v.textContent : '', tip: v ? (v.title || '') : '', h: h ? Math.round(h.getBoundingClientRect().height) : 0,
          canvas: p.querySelectorAll('canvas').length, modes: [].map.call(p.querySelectorAll('.jhbl-modes button'), b => b.textContent),
          sym: String(window.jhActive || ''), state: window.JHBetaLead ? window.JHBetaLead.state() : null}; }"""
WANT = {"BTCUSD": "Crypto", "SOLUSD": "Crypto", "^GSPC": "US market", "NVDA": "Chips", "GLD": "Gold"}


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(90):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 100 && window.JHBetaLead && window.jhToggleIndicator)") is True:
            page.wait_for_timeout(2500)
            return True
        page.wait_for_timeout(1000)
    return False


with report(NAME) as r:
    import boto3
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    r.section("1. engine")
    spec = importlib.util.spec_from_file_location("bl_lambda", str(ROOT / "aws/lambdas/justhodl-beta-leaders/source/lambda_function.py"))
    LF = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(LF)
    try:
        out = LF.run({"lists": True, "budget": 1500, "workers": 10})
        for n in out.get("group_notes") or []:
            r.log("note: " + n)
        for g in out.get("groups") or []:
            if g["id"] in ("gold", "silver", "crypto", "semis", "us"):
                r.log("%s: %s | edge %s | record %s" % (g["id"], json.dumps(g.get("reading")), g.get("edge"), json.dumps(g.get("record"))))
        check(len(out.get("groups") or []) >= 19, "engine built %d groups" % len(out.get("groups") or []))
    except Exception as e:  # noqa: BLE001
        check(False, "engine run failed: %s" % e)
    s3 = boto3.client("s3", region_name="us-east-1")
    idx = json.loads(s3.get_object(Bucket=LF.BUCKET, Key=LF.GROUPS_DOC)["Body"].read())
    for g in idx["groups"]:
        if g["id"] in ("gold", "silver"):
            r.log("%s betas now: %s" % (g["id"], json.dumps((g.get("members_now") or {}).get("betas"))))
    try:
        cfg = boto3.client("lambda", region_name="us-east-1").get_function(FunctionName=FN)["Configuration"]
        r.log("lambda %s, %s MB, %s s, %s" % (cfg["LastModified"], cfg.get("MemorySize"), cfg.get("Timeout"), cfg.get("LastUpdateStatus")))
    except Exception as e:  # noqa: BLE001
        r.log("lambda not read: %s" % str(e)[:100])

    r.section("2. site")
    live = False
    while time.time() - T0 < 30 * 60:
        try:
            if 'VERSION="2.0.0"' in p8040.get("/jh-chart-betalead.js"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "justhodl.ai serves jh-chart-betalead.js 2.0.0"):
        sys.exit(1)

    r.section("3. chart.html in a real browser")
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True)):
            r.section(name)
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            syms = ["BTCUSD", "NVDA"] if phone else ["BTCUSD", "SOLUSD", "^GSPC", "NVDA", "GLD"]
            for sym in syms:
                ok = False
                for _ in range(3):
                    ok = wait(page, "%s/chart.html?s=%s&nocache=%d" % (BASE, sym.replace("^", "%5E"), time.time() * 1000))
                    if ok:
                        break
                    page.wait_for_timeout(15000)
                if not ok:
                    fails.append("%s %s: chart did not load bars" % (name, sym))
                    continue
                safe_eval(page, "() => { try { localStorage.setItem('jh-beta-mode', 'move'); } catch (e) {} window.jhToggleIndicator('xbeta', true); return 1; }")
                p = None
                for _ in range(45):
                    p = safe_eval(page, PANE)
                    if p and p.get("read") and "loading" not in p["read"]:
                        break
                    page.wait_for_timeout(1000)
                r.log("%s %s pane: %s" % (name, sym, json.dumps(p)[:1800]))
                want = WANT[sym]
                read = (p or {}).get("read") or ""
                good = read.startswith(want + " ") and not any(w in read for w in ("could not", "NaN", "undefined", "no own group"))
                good = good and (p or {}).get("canvas", 0) >= 1 and (p or {}).get("h", 0) >= 30
                if not phone:
                    good = good and "Early years" in (p or {}).get("tip", "") and "Later years" in (p or {}).get("tip", "") and (p or {}).get("modes") == ["Move", "YoY", "Lines", "Rank"]
                check(good, "%s %s reads the %s pair: %s" % (name, sym, want, read[:300]))
                page.evaluate("() => { const p = document.querySelector(\".osc[data-oid='xbeta']\"); if (p) p.scrollIntoView({block:'end'}); }")
                page.wait_for_timeout(800)
                key = "%s-%s" % (name, sym.replace("^", "").lower())
                shots[key] = page.screenshot(type="jpeg", quality=60)
                if sym == "NVDA" and not phone:
                    for m in ("yoy", "lines", "rank"):
                        try:
                            page.click(".osc[data-oid='xbeta'] .jhbl-modes button[data-bl-mode='%s']" % m, timeout=6000)
                        except Exception as e:  # noqa: BLE001
                            fails.append("NVDA %s button: %s" % (m, str(e)[:120]))
                            continue
                        page.wait_for_timeout(1800)
                        q = safe_eval(page, PANE) or {}
                        check((q.get("state") or {}).get("mode") == m and q.get("canvas", 0) >= 1, "NVDA %s view draws (%s)" % (m, (q.get("read") or "")[:160]))
                        shots["desktop-nvda-" + m] = page.screenshot(type="jpeg", quality=60)
                    safe_eval(page, "() => { window.JHBetaLead.setMode('move'); return 1; }")
            r.kv(page_errors=errs[:6])
            if [e for e in errs if "BetaLead" in e or "betalead" in e.lower()]:
                fails.append("%s: page errors from the pane %s" % (name, errs[:3]))
            safe_eval(page, "() => window.jhToggleIndicator('xbeta', false)")
            ctx.close()
        br.close()

    for nm, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (nm, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(problems=len(fails), fails=fails[:12], screenshots=len(shots))
    if fails:
        r.fail("beta vs leaders per market: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("beta vs leaders per market live on desktop and phone: Bitcoin, Solana, S&P 500, NVIDIA, GLD")
