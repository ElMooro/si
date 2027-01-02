"""ops 19021 - read only: where India's output producer price index can be read with its months of a year ago. Certificates are always checked. Writes nothing."""
import re
import ssl
import subprocess
import sys
import tempfile
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-tradingview" / "source")]
NAME = "ops_19021_india_ppi_probe2"
UA = {"User-Agent": "Mozilla/5.0 (compatible; research data reader)"}


def raw(url, ctx=None, timeout=45):
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout, context=ctx) as r:
        return r.read()


def main():
    import yearly_web as W
    from ops_report import report
    with report(NAME) as rep:
        d = tempfile.mkdtemp()
        leaf = d + "/leaf.pem"
        Path(leaf).write_text(ssl.get_server_certificate(("eaindustry.nic.in", 443), timeout=30))
        chain, at = "", leaf
        for i in range(3):
            text = subprocess.run(["openssl", "x509", "-in", at, "-noout", "-text"], capture_output=True, text=True).stdout
            aia = re.findall(r"CA Issuers - URI:(\S+)", text)
            print("cert", i, re.findall(r"(?:Issuer|Subject): .*|Not After : .*", text), aia)
            if not aia:
                break
            der = raw(aia[0])
            pem = subprocess.run(["openssl", "x509", "-inform", "DER"], input=der, capture_output=True).stdout.decode()
            chain += pem
            at = d + "/c%d.pem" % i
            Path(at).write_text(pem)
            Path(d + "/chain.pem").write_text(chain)
            ok = subprocess.run(["openssl", "verify", "-untrusted", d + "/chain.pem", leaf], capture_output=True, text=True)
            print("chain", ok.returncode, ok.stdout.strip(), ok.stderr.strip()[:200])
            if ok.returncode == 0:
                break
        else:
            ok = None
        if ok and ok.returncode == 0:
            print("PEM", chain.replace("\n", "|"))
            ctx = ssl.create_default_context()
            ctx.load_verify_locations(cadata=chain)
            seen = {}
            for u in ("https://eaindustry.nic.in/", "https://eaindustry.nic.in/download_data_2223.asp", "https://eaindustry.nic.in/ppi_download_data.asp", "https://eaindustry.nic.in/download_data_ppi.asp"):
                try:
                    p = raw(u, ctx).decode("utf-8", "replace")
                    seen[u] = p
                    print("ea", u, len(p), [(h, W.words(x)[:60]) for h, x in re.findall(r'<a[^>]+href="([^"]+)"[^>]*>(.*?)</a>', p, re.S | re.I) if re.search(r"ppi|producer|2223|download|index", h + x, re.I)][:60])
                except Exception as e:
                    print("ea", u, type(e).__name__, str(e)[:120])
            import urllib.parse
            for h in sorted({h for h, x in re.findall(r'<a[^>]+href="([^"]+)"[^>]*>(.*?)</a>', " ".join(seen.values()), re.S | re.I) if re.search(r"ppi|producer", h + x, re.I) and not h.endswith(".pdf")})[:8]:
                u = urllib.parse.urljoin("https://eaindustry.nic.in/", h)
                if u.startswith("https://eaindustry.nic.in/"):
                    try:
                        b = raw(u, ctx)
                        p = b.decode("utf-8", "replace")
                        print("sub", u, len(b), b[:4], re.findall(r'(?:href|action|src|value)="([^"]*(?:xls|csv|ppi|PPI)[^"]*)"', p)[:30], W.words(p)[:300] if b[:1] == b"<" or b"<html" in b[:500].lower() else "")
                    except Exception as e:
                        print("sub", u, type(e).__name__, str(e)[:120])
        rep.kv(done=1)
    print("GREEN")


if __name__ == "__main__":
    main()
