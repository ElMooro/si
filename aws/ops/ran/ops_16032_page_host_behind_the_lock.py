"""ops 16032 - read-only: what the page host behind the sign-in lock still hands to somebody who asks it directly. Findings sealed."""
from pathlib import Path
import http.client
import socket
import ssl
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws/ops/checks"), str(ROOT / "aws/ops"), str(ROOT / "aws/shared")]
import sealed_report  # noqa: E402
from ops_report import report  # noqa: E402


class There(http.client.HTTPSConnection):
    def __init__(self, ip, host):
        ctx = ssl.create_default_context(); ctx.check_hostname = False; ctx.verify_mode = ssl.CERT_NONE   # looks at what is served, sends nothing
        super().__init__(host, timeout=20, context=ctx); self.ip = ip

    def connect(self):
        self.sock = self._context.wrap_socket(socket.create_connection((self.ip, 443), 20), server_hostname=self.host)


def main():
    out = []
    with report("ops_16032_page_host_behind_the_lock") as rep:
        for ip in ("185.199.108.153", "185.199.111.153"):
            for host in ("justhodl.ai", "elmooro.github.io"):
                for p in ("/", "/chart.html", "/jh-chart-engine.js", "/sitemap.xml", "/desktop/registry.json", "/data/tv-symbol-resolver.json", "/data/report.json"):
                    c = There(ip, host)
                    try:
                        c.request("GET", p, headers={"User-Agent": "Mozilla/5.0"}); r = c.getresponse(); b = r.read()
                        out.append("%s %s %s: %s %d %s" % (ip, host, p, r.status, len(b), r.getheader("Location") or b[:60]))
                    except Exception as e:  # noqa: BLE001
                        out.append("%s %s %s: %s" % (ip, host, p, type(e).__name__))
                    finally:
                        c.close()
        rep.lines.append("```\n" + sealed_report.seal("\n".join(out)) + "```\n")
        rep.log("done, findings sealed")


if __name__ == "__main__":
    main()
