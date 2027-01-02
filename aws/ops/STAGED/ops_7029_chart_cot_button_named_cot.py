"""ops 7029 - read-only: the chart's COT button is named COT, on the live site, in a real browser. Re-runnable.
Nothing is written, nothing is invoked.

Khalid, 2026-11-28: "do you have an icon in chart.html for cot? if not add it and name it COT".  The button was
there (ops 7027), labelled "COT extremes".  Its name on the bar is now COT: same button, same place, same click.

  1. chart.html as served names the new address of the bar's script, and that script carries the name
  2. in a real browser: the button reads COT, sits where it sat, is shown, and nothing else on the bar moved
  3. a real click on it opens the COT desk inside the chart
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import importlib.util
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7029_chart_cot_button_named_cot"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
BUST = "&cot=20261128b&"
BAR = """() => {
  const all = [...document.querySelectorAll('button.wsdesk')];
  const b = document.getElementById('btn-cot'), q = b.getBoundingClientRect();
  const txt = (e) => (e ? e.textContent : null);
  return {
    ids: all.map(x => x.id),
    label: txt(b.querySelector('.l')), glyph: txt(b.querySelector('.g')), title: b.title,
    seen: b.innerText.replace(/\\n+/g, ' / '),
    shown: q.width > 0 && q.height > 0 && getComputedStyle(b).visibility !== 'hidden',
    box: [q.left, q.top, q.width, q.height],
    longName: all.filter(x => /cot extremes/i.test(x.innerText)).map(x => x.id),
    named: all.filter(x => txt(x.querySelector('.l')) === 'COT').map(x => x.id),
    neighbours: all.slice(Math.max(0, all.indexOf(b) - 2), all.indexOf(b) + 3).map(x => txt(x.querySelector('.l'))),
    scripts: [...document.scripts].map(s => s.src).filter(s => /jh-chart-engine/.test(s))
  };
}"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"})
    with urllib.request.urlopen(req, timeout=40) as resp:
        return resp.read().decode("utf-8", "replace")


def main():
    from ops_report import report
    A = load("ops_6846")
    now = datetime.now(timezone.utc)
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("7029 - the chart's COT button is named COT, on the live site, %s" % now.isoformat(timespec="minutes"))

        r.section("1. What the site serves")
        html, waited = "", 0
        for attempt in range(40):               # the pages build takes a few minutes to reach the edge: wait for it, up to ten minutes
            try:
                html = fetch(BASE + "/chart.html?t=%d" % (time.time() * 1000))
            except Exception as exc:            # noqa: BLE001
                r.log("chart.html not read (%s)" % str(exc)[:100])
            if BUST in html:
                break
            time.sleep(15)
            waited += 15
        tags = re.findall(r'<script src="(/jh-chart-engine\.js\?[^"]*)"></script>', html)
        check(len(tags) == 1 and BUST in tags[0] and tags[0].endswith("&ldr=20261105"), "chart.html as served (after %d s) names the bar's script at its new address: ...%s" % (
            waited, (tags[0][tags[0].find("&eva="):] if tags else None)))
        engine = fetch(BASE + tags[0]) if tags else ""
        m = re.search(r"<button class='wsico wsdesk' id=btn-cot title='([^']+)'><span class=g>([^<]+)</span><span class=l>([^<]+)</span></button>", engine)
        check(bool(m) and m.group(2) == "COT" and m.group(3) == "COT" and m.group(1).startswith("COT · ") and engine.count("id=btn-cot ") == 1,
              "that script holds one COT button: glyph \"%s\", name \"%s\", tooltip \"%s\"" % ((m.group(2), m.group(3), m.group(1)) if m else (None, None, None)))

        r.section("2. In a real browser")
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            ctx = browser.new_context(viewport={"width": 1600, "height": 950}, user_agent=UA)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:200]))
            page.goto(BASE + "/chart.html?s=SPY&t=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_selector("#btn-cot", timeout=45000)
            page.wait_for_function("() => typeof window.jhOpenWorkspace === 'function'", timeout=45000)
            page.wait_for_timeout(1500)
            bar = page.evaluate(BAR)
            ids = bar["ids"]
            at = ids.index("btn-cot")
            r.log("the browser loaded the bar's script from ...%s" % [s[s.find("&eva="):] for s in bar["scripts"]])
            check(bar["label"] == "COT" and bar["glyph"] == "COT" and bar["named"] == ["btn-cot"] and bar["longName"] == [],
                  "the button's name on the bar is \"%s\" (glyph \"%s\"; as the eye reads it: \"%s\"); buttons still reading \"COT extremes\": %s" % (
                      bar["label"], bar["glyph"], bar["seen"], bar["longName"]))
            check(bar["title"].startswith("COT · ") and "extremes" not in bar["title"].lower()[:14], "its tooltip starts with the name: \"%s\"" % bar["title"])
            check(len(ids) == 58 and len(set(ids)) == 58 and ids[at - 1] == "btn-rmap" and ids[at + 1] == "btn-gm" and ids[at + 12] == "btn-auc" and ids.index("btn-ldr") == ids.index("btn-13f") + 1
                  and ids.index("btn-eva") == ids.index("btn-val") + 1,
                  "it sits where it sat: %s; %d desk buttons, none twice; 13F and Leaders still neighbours, EVA still follows Value" % (bar["neighbours"], len(ids)))
            page.mouse.move(700, 3)                 # the toolbar hides until the pointer reaches the top edge
            try:
                page.wait_for_selector("#jh-ah-top.show", timeout=6000)
            except Exception:                   # noqa: BLE001
                pass
            page.wait_for_timeout(400)
            page.evaluate("() => document.getElementById('btn-cot').scrollIntoView({ inline: 'center', block: 'nearest' })")
            page.wait_for_timeout(300)
            seen = page.evaluate(BAR)
            box = seen["box"]
            check(seen["shown"] and box[2] > 20 and 0 <= box[0] < 1600 and 0 <= box[1] < 200, "with the bar open the button is on screen at %s, %d x %d px, reading \"%s\"" % (
                [round(x) for x in box[:2]], box[2], box[3], seen["seen"]))
            shots["1-bar"] = page.screenshot(type="jpeg", quality=85, clip={"x": max(0, min(box[0] - 420, 700)), "y": max(0, box[1] - 14), "width": 900, "height": box[3] + 30})

            r.section("3. A click on it")
            try:
                page.mouse.move(box[0] + box[2] / 2, box[1] + box[3] / 2)
                page.click("#btn-cot", timeout=6000)
                how = "a real click at %s" % [round(x) for x in box[:2]]
            except Exception as exc:            # noqa: BLE001
                how = None
                r.log("the pointer could not click it (%s)" % str(exc)[:120])
            check(bool(how), "the pointer reaches the button and clicks it (%s)" % how)
            if not how:
                page.evaluate("() => document.getElementById('btn-cot').click()")
            page.wait_for_selector("#ws-overlay.on iframe", timeout=20000)
            src = page.evaluate("() => document.querySelector('#ws-overlay iframe').getAttribute('src')")
            n_tiles, f_status = 0, ""
            try:                                # the frame takes a moment to leave about:blank: wait inside it
                inner = page.frame_locator("#ws-overlay iframe")
                inner.locator(".cd-tile").first.wait_for(timeout=60000)
                page.wait_for_timeout(800)
                n_tiles = inner.locator(".cd-tile").count()
                f_status = inner.locator(".cd-status").inner_text()
            except Exception as exc:            # noqa: BLE001
                r.log("the desk inside the chart was not read: %s" % str(exc)[:160])
            check("cot-extremes.html" in (src or "") and n_tiles >= 60 and "Next:" in f_status,
                  "the click opens the COT desk inside the chart: %s, %d market tiles, status line \"%s\"" % (src, n_tiles, f_status.replace("\n", " ")[:170]))
            check(errs == [], "no script errors on the chart: %s" % errs[:3])
            page.wait_for_timeout(600)
            shots["2-desk-in-chart"] = page.screenshot(type="jpeg", quality=45)
            ctx.close()
            browser.close()

        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(failed_checks=len(fails))
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("LIVE: the chart's COT button is named COT, where it was, and a click opens the desk")


if __name__ == "__main__":
    main()
