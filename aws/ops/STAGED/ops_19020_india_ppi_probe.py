"""ops 19020 - read only: where India's output producer price index can be read with its months of a year ago. Certificates are always checked. Writes nothing."""
import re
import ssl
import subprocess
import sys
import tempfile
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-tradingview" / "source")]
NAME = "ops_19020_india_ppi_probe"
UA = {"User-Agent": "Mozilla/5.0 (compatible; research data reader)"}


def raw(url, ctx=None, timeout=45):
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout, context=ctx) as r:
        return r.read()


def main():
    import yearly_web as W
    from ops_report import report
    with report(NAME) as rep:
        try:
            t = raw("https://api.mospi.gov.in/static/js/main.addddd18.js").decode("utf-8", "replace")
            print("mospi js", len(t), sorted(set(re.findall(r"/api/[A-Za-z_/]+", t)))[:80], sorted(set(re.findall(r"[^\"']{0,60}(?:PPI|ppi/|producer price)[^\"']{0,80}", t, re.I)))[:15])
        except Exception as e:
            print("mospi js", type(e).__name__, str(e)[:120])
        for u in ("https://api.mospi.gov.in/api/wpi/getWpiRecords?base_year=2022-23&year=2025&month_code=6&limit=3", "https://api.mospi.gov.in/api/ppi/getPPIRecords?limit=3", "https://api.mospi.gov.in/api/oppi/getOppiRecords?limit=3"):
            try:
                print("mospi", u, raw(u).decode("utf-8", "replace")[:500])
            except Exception as e:
                print("mospi", u, type(e).__name__, str(e)[:100])
        d = tempfile.mkdtemp()
        leaf = d + "/leaf.pem"
        Path(leaf).write_text(ssl.get_server_certificate(("eaindustry.nic.in", 443), timeout=30))
        text = subprocess.run(["openssl", "x509", "-in", leaf, "-noout", "-text"], capture_output=True, text=True).stdout
        aia = re.findall(r"CA Issuers - URI:(\S+)", text)
        print("leaf", re.findall(r"(?:Issuer|Subject): .*", text), aia)
        if aia:
            Path(d + "/i.der").write_bytes(raw(aia[0]))
            for form in ("DER", "PEM"):
                pem = subprocess.run(["openssl", "x509", "-inform", form, "-in", d + "/i.der"], capture_output=True, text=True).stdout
                if pem:
                    break
            Path(d + "/i.pem").write_text(pem)
            ok = subprocess.run(["openssl", "verify", "-untrusted", d + "/i.pem", leaf], capture_output=True, text=True)
            print("chain", ok.stdout.strip(), ok.stderr.strip()[:200])
            if ok.returncode == 0:
                print("PEM", pem.replace("\n", "|"))
                ctx = ssl.create_default_context()
                ctx.load_verify_locations(cadata=pem)
                for u in ("https://eaindustry.nic.in/", "https://eaindustry.nic.in/download_data_2223.asp", "https://eaindustry.nic.in/ppi_download_data.asp"):
                    try:
                        p = raw(u, ctx).decode("utf-8", "replace")
                        print("ea", u, len(p), [(h, W.words(x)[:60]) for h, x in re.findall(r'<a[^>]+href="([^"]+)"[^>]*>(.*?)</a>', p, re.S | re.I) if re.search(r"ppi|producer|2223|download|index", h + x, re.I)][:60])
                    except Exception as e:
                        print("ea", u, type(e).__name__, str(e)[:120])
        rep.kv(done=1)
    print("GREEN")


if __name__ == "__main__":
    main()
