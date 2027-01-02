"""ops 16043 - read-only: asks every route that our five Workers name, as a stranger, with GET, HEAD and OPTIONS (nothing is written), and compares what is
answered with the watch's list of what is open on purpose, so a false alarm is found here first. Carries the mark of our own checks. Findings sealed."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts"), str(ROOT / "aws/ops/checks"), str(ROOT / "aws/ops"), str(ROOT / "aws/shared")]
import own_check  # noqa: E402
import sealed_report  # noqa: E402
import stranger_watch as w  # noqa: E402
from ops_report import report  # noqa: E402

AT = {"justhodl-door": "https://justhodl.ai", "justhodl-second-address": "https://00s.co", "justhodl-data-proxy": "https://justhodl-data-proxy.raafouis.workers.dev",
      "justhodl-ai-proxy": "https://api.justhodl.ai", "justhodl-yahoo-proxy": "https://justhodl-yahoo-proxy.raafouis.workers.dev"}
MORE = ("/", "/health", "/robots.txt", "/favicon.ico", "/index.html", "/chart.html", "/data/ai.json", "/data/desktop/app-index.json", "/data/desktop/latest.yml", "/app-return.html", "/quote?ids=SPY",
        "/quotes?symbols=SPY", "/chart/SPY", "/options/SPY", "/search?q=SPY", "/auth-config.js", "/jh-landing.js", "/_door/", "/_door/status", "/_door/shim.js", "/_two/shim.js")


def main():
    asks = []
    for name, base in AT.items():
        src = "".join(p.read_text() for p in sorted((ROOT / "cloudflare/workers" / name / "src").glob("*.js")))
        paths = set(re.findall(r"""["'`](/[A-Za-z_][\w./-]{1,60})["'`]""", src)) | set(MORE)
        asks += [(name, base, p, m) for p in sorted(paths) for m in ("GET", "HEAD", "OPTIONS")]

    def one(a):
        name, base, p, m = a
        try:
            st, body = w.ask_as_nobody(base + p, m, own_check.headers(base + p))
        except OSError as e:
            return (*a, type(e).__name__, b"")
        return (*a, st, body)
    with report("ops_16043_everything_a_stranger_may_read") as rep:
        with ThreadPoolExecutor(12) as ex:
            got = list(ex.map(one, asks))
        answered = [g for g in got if g[4] in w.CONTENT]
        news = [g for g in answered if not w.OPEN[g[0]].match(g[2].split("?")[0]) and not (g[3] != "HEAD" and w.says_nothing(g[4], g[5]))]
        out = ["%s %s %s: %s, %d bytes, on the list %s, %s" % (n, m, p, st, len(b), bool(w.OPEN[n].match(p.split("?")[0])), b[:90]) for n, _, p, m, st, b in answered]
        out += ["NOT KNOWN: %s %s %s" % (g[0], g[3], g[2]) for g in news] + ["no answer: %s %s %s" % (g[2], g[3], g[4]) for g in got if not isinstance(g[4], int)]
        rep.lines.append("```\n" + sealed_report.seal("\n".join(out)) + "```\n")
        rep.log("done, sealed: %d questions, %d answered with something, %d of them not known to the watch" % (len(got), len(answered), len(news)))


if __name__ == "__main__":
    main()
