"""ops 16042 - read-only, after the data proxy's change of Dec 26: a stranger's preflight brings no content on any route the Worker names, a
stranger's question is refused, our engines and the installed app get their answers as before, and three pages draw in the app. Findings sealed."""
from pathlib import Path
from urllib.parse import quote, urlsplit
import http.client
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws/ops/checks"), str(ROOT / "aws/ops"), str(ROOT / "aws/shared")]
import door_browser as door  # noqa: E402
import jh_pass  # noqa: E402
import own_check  # noqa: E402
import sealed_report  # noqa: E402
from ops_report import report  # noqa: E402

BASE = "https://justhodl-data-proxy.raafouis.workers.dev"
READS = ("/data/market-tape.json", "/data/ai.json", "/data/moves.json", "/quotes?symbols=SPY,AAPL", "/yf-ohlc?symbol=SPY&range=1mo&interval=1d")


def ask(url, method="GET", headers=None):
    u = urlsplit(url)
    c = http.client.HTTPSConnection(u.netloc, timeout=40)
    try:
        c.request(method, u.path + ("?" + u.query if u.query else ""), headers={"User-Agent": "Mozilla/5.0 JustHodl-ops", "Accept": "*/*", **own_check.headers(url), **(headers or {})})
        r = c.getresponse()
        return r.status, len(r.read())
    except Exception as e:  # noqa: BLE001
        return type(e).__name__, 0
    finally:
        c.close()


def main():
    for a in (["-m", "pip", "install", "-q", "playwright"], ["-m", "playwright", "install", "--with-deps", "chromium"]):      # as the other browser proofs do
        subprocess.run([sys.executable, *a], check=True, stdout=subprocess.DEVNULL)
    from playwright.sync_api import sync_playwright
    out, bad = [], 0
    src = (ROOT / "cloudflare/workers/justhodl-data-proxy/src/index.js").read_text()
    routes = sorted(set(re.findall(r"""pathname(?: ===|\.startsWith\()\s*["'](/[\w/.-]*)["']""", src)) | {r.split("?")[0] for r in READS})
    with report("ops_16042_after_the_preflight_repair") as rep:
        for r in routes:
            st, n = ask(BASE + r + "?u=" + quote("https://www.boj.or.jp/en/", safe=""), "OPTIONS", {"Origin": "https://elsewhere.example"})
            fine = n <= 40
            bad += not fine
            out.append("stranger preflight %s: %s, %d bytes%s" % (r, st, n, "" if fine else "  <-- CONTENT"))
        app = {"Cookie": "%s=%s" % (door.NAME, door.cookie_value()), "X-JH-App": door.APP}
        for r in READS:
            got = {who: ask(BASE + r, headers=h) for who, h in (("stranger", {}), ("engine", jh_pass.headers(BASE + r)), ("app", app))}
            bad += got["stranger"][0] != 401 or got["engine"][0] != 200 or got["app"][0] != 200
            out.append("%s: %s" % (r, got))
        with sync_playwright() as p:
            b = p.chromium.launch()
            c = b.new_context(viewport={"width": 1400, "height": 900})
            c.add_cookies([door.cookie()])
            c.route("**/*", door.as_the_app())
            for page in ("chart.html", "home.html", "moves.html"):
                g, seen = c.new_page(), []
                g.on("response", lambda r, seen=seen: seen.append((r.status, r.url)) if door.OURS.match(r.url) else None)
                g.goto("https://justhodl.ai/" + page, wait_until="domcontentloaded")
                g.wait_for_timeout(9000)
                shut = [u[:90] for s, u in seen if s in (401, 403)]
                out.append("%s in the app: %d answers of ours, %d refused %s; words on the page %d" % (page, len(seen), len(shut), shut[:4], len(g.inner_text("body").split())))
                g.close()
            b.close()
        rep.lines.append("```\n" + sealed_report.seal("\n".join(out)) + "```\n")
        rep.log("done, findings sealed; %d not as expected among %d routes and %d reads" % (bad, len(routes), len(READS)))


if __name__ == "__main__":
    main()
