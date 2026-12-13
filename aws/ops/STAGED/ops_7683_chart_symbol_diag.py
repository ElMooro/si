"""ops 7683 - read-only: does chart.html#s=NVDA load NVDA right now?

The desktop app's Windows check (Dec 13, 00:58 UTC) found the NVDA chart tab with no active symbol and the
"This stock" section empty, though the 22:09 UTC run passed. This opens chart.html#s=NVDA in a browser,
records window.jhActive, script errors, failed requests and console errors, and the data proxy answers the
chart asks for. Changes nothing.
"""
from pathlib import Path
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7683_chart_symbol_diag"
BASE = "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main():
    from ops_report import report
    A = load("ops_6846")
    with report(NAME) as r:
        r.heading("ops 7683 - chart.html#s=NVDA, read-only")
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            for label, url in (("hash", BASE + "/chart.html#s=NVDA"), ("plain", BASE + "/chart.html")):
                r.section("chart.html (%s)" % label)
                ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
                page = ctx.new_page()
                errs, cons, bad, asks = [], [], [], []
                page.on("pageerror", lambda e: errs.append(str(e)[:240]))
                page.on("console", lambda m: cons.append((m.type + ": " + m.text)[:240]) if m.type in ("error", "warning") else None)
                page.on("requestfailed", lambda q: bad.append((q.url[:160] + " " + str(q.failure))[:240]))
                page.on("response", lambda s: asks.append("%s %s" % (s.status, s.url[:170])) if (s.status >= 400 or "quote" in s.url or "ohlc" in s.url or "/eod" in s.url or "bars" in s.url) else None)
                try:
                    page.goto(url, wait_until="domcontentloaded", timeout=90000)
                except Exception as exc:  # noqa: BLE001
                    r.fail("goto: %s" % str(exc)[:200])
                active = ""
                for _ in range(45):
                    try:
                        active = page.evaluate("() => String(window.jhActive || '')")
                    except Exception:  # noqa: BLE001
                        active = ""
                    if active:
                        break
                    page.wait_for_timeout(1000)
                info = {}
                try:
                    info = page.evaluate("""() => ({ hash: location.hash, title: document.title,
                      fns: ['jhSetLayout','jhToggleIndicator','jhLoadSymbol','jhReversalSummary'].map(f => f + ':' + typeof window[f]).join(' '),
                      status: [...document.querySelectorAll('[id*=status],[class*=status]')].map(e => (e.innerText||'').trim()).filter(Boolean).slice(0, 4) })""")
                except Exception as exc:  # noqa: BLE001
                    info = {"err": str(exc)[:200]}
                (r.ok if active else r.fail)("jhActive after load: %r" % active)
                r.log("page: %s" % json.dumps(info)[:600])
                r.log("script errors (%d): %s" % (len(errs), " | ".join(errs[:6])))
                r.log("console (%d): %s" % (len(cons), " | ".join(cons[:10])))
                r.log("failed requests (%d): %s" % (len(bad), " | ".join(bad[:8])))
                r.log("data answers (%d): %s" % (len(asks), " | ".join(asks[:14])))
                ctx.close()
            browser.close()


if __name__ == "__main__":
    main()
