"""ops 7017 - read-only check: does chart.html carry a button that opens regime-map.html?

Khalid, 2026-11-28 14:42 ET: "check if : https://justhodl.ai/regime-map.html have an icon on chart.html if not add one".

The repository says yes (button btn-rmap "Risk Map", workspace entry riskmap -> /regime-map.html, added 2026-11-24).
This looks at the live site in a real browser: the button is on the chart's bar, a real pointer click on it opens
regime-map.html in the chart's workspace, and the map inside is drawn. Nothing is written, nothing is invoked.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import importlib.util
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7017_risk_map_button_check"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main():
    from ops_report import report
    A = load("ops_6846")
    fails, shots = [], {}
    with report(NAME) as r:
        def ck(ok, text):
            (r.ok if ok else r.fail)(text)
            if not ok:
                fails.append(text)

        r.heading("7017 - the Risk Map button on the chart, live, %s" % datetime.now(timezone.utc).isoformat(timespec="minutes"))
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            ctx = browser.new_context(viewport={"width": 1600, "height": 950}, user_agent=UA)
            page, errors = ctx.new_page(), []
            page.on("pageerror", lambda e: errors.append(str(e)[:200]))
            page.goto("%s/chart.html?s=SPY&nocache=%d" % (BASE, int(time.time())), wait_until="domcontentloaded", timeout=120000)
            page.wait_for_selector("#btn-rmap", timeout=90000, state="attached")
            page.wait_for_function("() => (window.lastBars || []).length > 300 && typeof window.jhOpenWorkspace === 'function'", timeout=90000)
            page.wait_for_timeout(1200)
            desks = page.evaluate("() => Array.from(document.querySelectorAll('#tfbar .wsdesk')).map(x => x.id)")
            at = desks.index("btn-rmap") if "btn-rmap" in desks else -1
            r.log("desk buttons on the bar (%d); around it: %s" % (len(desks), " ".join(desks[max(0, at - 2):at + 3])))
            ck(at >= 0 and desks.count("btn-rmap") == 1, "the chart's bar carries the Risk Map button, once (button %d of %d, between %s and %s)" % (at + 1, len(desks), desks[at - 1] if at > 0 else "-", desks[at + 1] if at + 1 < len(desks) else "-"))
            page.mouse.move(700, 3)
            try:
                page.wait_for_selector("#jh-ah-top.show", timeout=6000)
            except Exception:  # noqa: BLE001
                pass
            page.evaluate("() => document.getElementById('btn-rmap').scrollIntoView({ inline: 'center', block: 'nearest' })")
            page.wait_for_timeout(400)
            b = page.evaluate("() => { const x = document.getElementById('btn-rmap'), q = x.getBoundingClientRect(); return { label: x.querySelector('.l').textContent, glyph: x.querySelector('.g').textContent, title: x.title, box: [q.left, q.top, q.width, q.height], vw: window.innerWidth, shown: q.width > 0 && q.height > 0 }; }")
            ck(b["shown"] and b["label"] == "Risk Map", "it is drawn on the bar: icon %s, label \"%s\", hint \"%s\"" % (b["glyph"], b["label"], b["title"]))
            shots["1-the-button-on-the-bar"] = page.screenshot(type="jpeg", quality=84, clip={"x": max(0, min(b["box"][0] - 300, b["vw"] - 760)), "y": max(0, b["box"][1] - 14), "width": 760, "height": b["box"][3] + 30})
            try:
                page.mouse.move(b["box"][0] + b["box"][2] / 2, b["box"][1] + b["box"][3] / 2)
                page.click("#btn-rmap", timeout=6000)
                how = "a real click at %s" % [round(x) for x in b["box"][:2]]
            except Exception as exc:  # noqa: BLE001
                how = None
                r.log("the pointer could not click it (%s)" % str(exc)[:160])
            ck(bool(how), "the pointer reaches it and clicks it (%s)" % how)
            if how:
                page.wait_for_selector("#ws-overlay.on iframe", timeout=20000)
                ov = page.evaluate("() => { const o = document.getElementById('ws-overlay'), f = o.querySelector('iframe'); return { src: f.getAttribute('src'), head: o.querySelector('.wshd span').textContent, open: o.querySelector('.wshd a').getAttribute('href') }; }")
                ck((ov["src"] or "").startswith("/regime-map.html") and "Risk Map" in (ov["head"] or ""), "the click opens %s in the chart's workspace under \"%s\"" % (ov["src"], ov["head"]))
                frame = None
                for _ in range(80):
                    frame = next((f for f in page.frames if f != page.main_frame and "/regime-map.html" in f.url), None)
                    if frame:
                        break
                    page.wait_for_timeout(250)
                try:
                    frame.wait_for_selector("#rm-app[data-ready='1']", timeout=90000)
                    page.wait_for_timeout(1500)
                    seen = frame.evaluate("() => ({ title: document.title, cells: document.querySelectorAll('#rm-app [data-sym], #rm-app .rm-cell, #rm-app .cell').length, text: (document.querySelector('#rm-app') || {}).innerText.length })")
                    ck(seen["text"] > 400, "the map inside is drawn (page \"%s\", %d characters of content)" % (seen["title"], seen["text"]))
                except Exception as exc:  # noqa: BLE001
                    ck(False, "the map inside did not finish drawing: %s" % str(exc)[:200])
                shots["2-regime-map-open-in-the-chart"] = page.screenshot(type="jpeg", quality=60)
                page.click("#wsx")
                page.wait_for_timeout(400)
                ck(page.evaluate("() => !document.getElementById('ws-overlay').classList.contains('on')"), "the workspace closes back to the chart")
            ck(not errors, "the chart threw no error (%s)" % (errors[:3] or "none"))
            browser.close()
        r.section("screenshots (jpeg, base64)")
        for k, img in sorted(shots.items()):
            b64 = base64.b64encode(img).decode("ascii")
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            r.lines.extend(b64[i:i + 16000] for i in range(0, len(b64), 16000))
            r.lines.append("SHOT-END -->")
        r.kv(failed_checks=len(fails))
        if fails:
            r.fail("%d check(s) failed" % len(fails))
            sys.exit(1)
        r.ok("chart.html has a button for regime-map.html: Risk Map")


if __name__ == "__main__":
    main()
