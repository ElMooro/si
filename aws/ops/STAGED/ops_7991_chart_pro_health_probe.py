"""ops 7991 - read-only: does chart-pro.html load clean in a real browser (desktop and phone)?

Khalid 2026-12-15 18:17 UTC: "I want you to add chart-pro chart as a second chart i can pull up ... keep [my current chart] as main
but i want to use chart-pro chart as a second opinion". Before pointing him at it, open chart-pro.html?s=<T> in a real browser and
record page errors, console errors, failed requests, how many bytes it pulls, whether the candles draw, and pictures. Read-only.
"""
import base64
import json
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

BASE = "https://justhodl.ai"
NAME = "ops_7991_chart_pro_health_probe"


def ensure_playwright(log):
    try:
        import playwright  # noqa: F401
    except Exception:  # noqa: BLE001
        log("installing playwright")
        subprocess.run([sys.executable, "-m", "pip", "install", "-q", "playwright"], check=True)
    from playwright.sync_api import sync_playwright
    return sync_playwright


def launch(p, log):
    try:
        return p.chromium.launch(channel="chrome", headless=True)
    except Exception as e:  # noqa: BLE001
        log("chrome channel unavailable (%s); installing chromium" % type(e).__name__)
        subprocess.run([sys.executable, "-m", "playwright", "install", "chromium", "--with-deps"], check=False)
        return p.chromium.launch(headless=True)


STATE_JS = """() => {
  const cv = [...document.querySelectorAll('canvas')].filter(c => c.width > 200 && c.height > 150 && c.offsetParent);
  const st = window.State || null;
  let t = null; try { t = st && (st.activeTicker || st.ticker); } catch (e) {}
  const txt = document.body ? document.body.innerText : '';
  return {title: document.title, canvases: cv.length, ticker: t, bars: (() => { try { return (st && (st.bars || st.candles || st.data || [])).length || 0; } catch (e) { return 0; } })(),
          has_error_text: /error|failed|unavailable/i.test(txt.slice(0, 4000)), height: document.documentElement.scrollHeight, width: document.documentElement.scrollWidth,
          vw: innerWidth};
}"""


def main():
    shots = {}
    with report(NAME) as r:
        r.heading("chart-pro health in a real browser")
        sp = ensure_playwright(r.log)
        with sp() as p:
            br = launch(p, r.log)
            for label, vp, mobile, syms in (("desktop", {"width": 1440, "height": 900}, False, ["NVDA", "SPY"]),
                                           ("phone", {"width": 390, "height": 844}, True, ["NVDA"])):
                ctx = br.new_context(viewport=vp, is_mobile=mobile, has_touch=mobile, device_scale_factor=2 if mobile else 1)
                page = ctx.new_page()
                errs, cons, bad, sizes = [], [], [], {"n": 0, "bytes": 0}

                def on_resp(resp, bad=bad, sizes=sizes):
                    sizes["n"] += 1
                    try:
                        sizes["bytes"] += int(resp.headers.get("content-length") or 0)
                    except Exception:  # noqa: BLE001
                        pass
                    if resp.status >= 400:
                        bad.append("%d %s" % (resp.status, resp.url[:160]))
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:240]))
                page.on("console", lambda m, cons=cons: cons.append(m.text[:240]) if m.type == "error" else None)
                page.on("requestfailed", lambda q, bad=bad: bad.append("FAILED %s %s" % ((q.failure or "")[:40], q.url[:160])))
                page.on("response", on_resp)
                navs = []
                page.on("framenavigated", lambda f, navs=navs, page=page: navs.append(f.url[:160]) if f == page.main_frame else None)
                for t in syms:
                    errs.clear(); cons.clear(); bad.clear(); navs.clear(); sizes["n"] = 0; sizes["bytes"] = 0
                    t0 = time.time()
                    try:
                        page.goto("%s/chart-pro.html?s=%s&nocache=%d" % (BASE, t, time.time() * 1000), wait_until="domcontentloaded", timeout=120000)
                    except Exception as e:  # noqa: BLE001
                        r.fail("%s %s: page did not open (%s)" % (label, t, str(e)[:120]))
                        continue
                    st = None
                    drawn_at = None
                    for i in range(60):
                        try:
                            st = page.evaluate(STATE_JS)
                        except Exception as e:  # noqa: BLE001  (the page navigated; wait and look again)
                            r.log("evaluate %d: %s" % (i, str(e)[:100]))
                            page.wait_for_timeout(1500)
                            continue
                        if st["canvases"] and drawn_at is None:
                            drawn_at = round(time.time() - t0, 1)
                        if st["canvases"] and i >= 12:
                            break
                        page.wait_for_timeout(1000)
                    page.wait_for_timeout(8000)
                    try:
                        st = page.evaluate(STATE_JS)
                    except Exception as e:  # noqa: BLE001
                        page.wait_for_timeout(3000)
                        st = page.evaluate(STATE_JS)
                    r.section("%s %s" % (label, t))
                    r.log("state %s, first canvas at %ss, requests %d, ~%.1f MB declared" % (json.dumps(st), drawn_at, sizes["n"], sizes["bytes"] / 1e6))
                    r.log("navigations %d: %s (final %s)" % (len(navs), json.dumps(navs[:8]), page.url[:160]))
                    r.log("page errors %d: %s" % (len(errs), json.dumps(errs[:12])))
                    r.log("console errors %d: %s" % (len(cons), json.dumps(cons[:15])))
                    r.log("bad requests %d: %s" % (len(bad), json.dumps(sorted(set(bad))[:30])))
                    shots["%s-%s" % (label, t)] = page.screenshot(type="jpeg", quality=55)
                ctx.close()
            br.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.ok("probe done (read-only)")
    sys.exit(0)


if __name__ == "__main__":
    main()
