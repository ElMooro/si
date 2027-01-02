"""ops 10736 (watchlist task, read only): (1) the certificate chain Casablanca's exchange site sends and the issuer address it
names, then the site's index list read with that issuer added to the normal trust store (verification stays on); (2) OKX's public
daily candles for CVX-USDT; (3) the UK Insolvency Service's monthly company insolvency table (seasonally adjusted line); (4) the
World Bank's world GDP growth. Nothing is written."""
import json
import pathlib
import re
import ssl
import subprocess
import sys
import tempfile
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/126.0 Safari/537.36", "Accept": "*/*"}


def get(u, ctx=None, headers=None, data=None):
    try:
        with urllib.request.urlopen(urllib.request.Request(u, data=data, headers=dict(UA, **(headers or {}))), timeout=60, context=ctx) as r:
            return r.status, r.headers.get("Content-Type", ""), r.read()
    except urllib.error.HTTPError as e:
        return e.code, "", e.read()[:300]
    except Exception as e:  # noqa: BLE001
        return None, "", repr(e).encode()[:200]


def main():
    with report("ops_10736_tls_and_apis") as r:
        out = subprocess.run(["bash", "-c", "echo | openssl s_client -connect www.casablanca-bourse.com:443 -servername www.casablanca-bourse.com -showcerts 2>/dev/null"],
                             capture_output=True, text=True, timeout=60).stdout
        subj = re.findall(r"^\s*\d+ s:(.*)$", out, re.M)
        iss = re.findall(r"^\s*i:(.*)$", out, re.M)
        r.log("CHAIN subjects %s issuers %s" % (subj, iss))
        leaf = re.search(r"-----BEGIN CERTIFICATE-----.*?-----END CERTIFICATE-----", out, re.S)
        aia = None
        if leaf:
            with tempfile.NamedTemporaryFile("w", suffix=".pem", delete=False) as f:
                f.write(leaf.group(0))
            txt = subprocess.run(["openssl", "x509", "-in", f.name, "-noout", "-text"], capture_output=True, text=True).stdout
            m = re.search(r"CA Issuers - URI:(\S+)", txt)
            aia = m.group(1) if m else None
        r.log("AIA %s" % aia)
        ctx = ssl.create_default_context()
        if aia:
            st, ct, der = get(aia)
            if st == 200 and der:
                pem = ssl.DER_cert_to_PEM_cert(der) if not der.startswith(b"-----") else der.decode()
                ctx.load_verify_locations(cadata=pem)
                r.log("intermediate loaded (%d bytes)" % len(der))
        for name, u in [("page", "https://www.casablanca-bourse.com/fr/live-market/marche-actions-indices"),
                        ("api_idx", "https://www.casablanca-bourse.com/api/proxy/fr/api/bourse/dashboard/grouped_index_watch?"),
                        ("api_idx2", "https://www.casablanca-bourse.com/api/proxy/fr/api/bourse_data/index_watch?page%5Blimit%5D=100"),
                        ("next_data", "https://www.casablanca-bourse.com/fr/live-market/indices")]:
            st, ct, raw = get(u, ctx)
            links = sorted(set(re.findall(rb'(/api/proxy/[A-Za-z0-9_/\-?=&%.\[\]]{5,160})', raw)))[:30]
            r.log("CASA|%s|%s|%s|%d|links %s|%s" % (name, st, ct[:30], len(raw), [x.decode() for x in links], raw[:500].decode("utf-8", "replace").replace("\n", " ")))
        st, ct, raw = get("https://www.okx.com/api/v5/market/history-candles?instId=CVX-USDT&bar=1Dutc&limit=5")
        r.log("OKX|%s|%s" % (st, raw[:400].decode("utf-8", "replace")))
        st, ct, raw = get("https://www.gov.uk/government/statistics/company-insolvencies-november-2026")
        csvs = sorted(set(re.findall(rb'https://assets\.publishing\.service\.gov\.uk/[^"\']+\.(?:csv|ods|xlsx)', raw)))
        r.log("UKINS|%s|%s" % (st, [c.decode() for c in csvs][:10]))
        st, ct, raw = get("https://api.worldbank.org/v2/country/WLD/indicator/NY.GDP.MKTP.KD.ZG?format=json&per_page=5")
        r.log("WB|%s|%s" % (st, raw[:500].decode("utf-8", "replace")))
        r.ok("done")


if __name__ == "__main__":
    main()
