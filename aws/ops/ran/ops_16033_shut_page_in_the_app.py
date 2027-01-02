"""ops 16033 - read-only: what the page of a shut door draws in the Windows app and in a browser that carries only an app key. No sign-in is used. Findings sealed."""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws/ops/checks"), str(ROOT / "aws/ops"), str(ROOT / "aws/shared")]
import door_browser as door  # noqa: E402
import sealed_report  # noqa: E402
from ops_report import report  # noqa: E402


def main():
    from playwright.sync_api import sync_playwright
    out = []
    with report("ops_16033_shut_page_in_the_app") as rep:
        with sync_playwright() as p:
            b = p.chromium.launch()
            for app in (True, False):
                c = b.new_context()
                c.add_cookies([{**door.cookie(), "name": "__Secure-jh_app", "value": door.APP}])
                if app:
                    c.add_init_script("if(window.top===window){window.asked=0;window.jhDesktop={isDesktop:true,link:function(){window.asked++},noSession:function(){}}}")
                g = c.new_page()
                g.on("console", lambda m: out.append("  console %s %s" % (m.type, m.text[:220])))
                g.on("pageerror", lambda e: out.append("  error %s" % str(e)[:220]))
                g.on("response", lambda r: out.append("  %s %s" % (r.status, r.url[:90])))
                g.goto("https://justhodl.ai/sharadar.html", wait_until="domcontentloaded"); g.wait_for_timeout(5000)
                out.append("%s: %s" % ("in the app" if app else "phone or browser with a key", g.evaluate("JSON.stringify({cls:document.documentElement.className,text:document.body.innerText,html:document.body.innerHTML.slice(0,900),jd:!!document.getElementById('jd')})")))
                c.close()
            b.close()
        rep.lines.append("```\n" + sealed_report.seal("\n".join(out)) + "```\n")
        rep.log("done, findings sealed")


if __name__ == "__main__":
    main()
