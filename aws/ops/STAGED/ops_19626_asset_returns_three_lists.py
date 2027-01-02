#!/usr/bin/env python3
"""ops 19626 - read only: three payout lists side by side (FMP, Sharadar, Yahoo) for the funds of asset-returns-bank.  Before it: why asset-returns-bank makes some funds look better than they were, and which.  For every fund in it: the bank's line, FMP's
dividend-adjusted line asked today, and three lines worked out from split-adjusted closes and a payout list (FMP's payouts as adjusted, FMP's payouts by
their splits, Sharadar's payouts), each held month by month against Sharadar's own adjusted closes.  Counts in the clear, figures sealed."""
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import base64
import gzip
import json
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared", "aws/lambdas/justhodl-asset-returns/source"):
    sys.path.insert(0, str(ROOT / p))
NAME, BUCKET = "ops_19626_asset_returns_three_lists", "justhodl-dashboard-live"
CERT = """-----BEGIN CERTIFICATE-----
MIIEGTCCAoGgAwIBAgIUSm2AYVFBqoThHwb1Bf4g2yptkJswDQYJKoZIhvcNAQEL
BQAwHDEaMBgGA1UEAwwRb3BzLXNlYWxlZC1yZXBvcnQwHhcNMjYxMjMwMTc0MzI3
WhcNMjcwMjI4MTc0MzI3WjAcMRowGAYDVQQDDBFvcHMtc2VhbGVkLXJlcG9ydDCC
AaIwDQYJKoZIhvcNAQEBBQADggGPADCCAYoCggGBAL1p0yv52xzTE+s7Gd8VMS+4
REsPt2MPKlbeBMsE73xy3rcgu2CrOKLXKKe5bXvddZNP49AyQhXwlfJLDGujxu/u
fQsk4k+dE4n/5TJ5NDXzJ38Jq4knv3dDBIh6l0Z4aSZjZIs16Q/YM98iFhHRd8gx
mr5XJRqU8VkS+rmUnin1fkf3VU7tHXiPxt4isTu6+cLFkgXWQlhMTj/pGLowJHyB
MmJrmul+IMRr+U3VDnXMR74mqhnEfYvPJ6UDgr0mySP5YPTcTTkUeDGLRRL8kBM8
dtQacWH4Iy8dVCr9eHtB7N+V9g7JnFnTHGqFYLjbJQ6q7HvyEbYlugDDJBZXcMYb
SoexYglPDISCcQd0WidJ5nmx/ATdiOVPSAz9KLRBX3of88FBYDl0Pu6pqxr+t19j
53Hg8WbsPN+KQ0yCBB34kEDtF2QWQn3rC/2u9+ZTK40jhfEPBNrE0ROhaQrDMJvv
jLUpwtdWmfpGVUUglwQYvfEGeObMnU+9MeugKLc1XwIDAQABo1MwUTAdBgNVHQ4E
FgQUzerDFkbO+nowkr+Ltm2dkVhXf1cwHwYDVR0jBBgwFoAUzerDFkbO+nowkr+L
tm2dkVhXf1cwDwYDVR0TAQH/BAUwAwEB/zANBgkqhkiG9w0BAQsFAAOCAYEAAXeV
hlA+6cPdHww75+BYT/oQ2d6BhWF31qWyxeNlcIc/lJPJuuEv1BiLu+cctbuP6oHM
jl6mv4z5TDP71MB7xHqb61tO7tGDKgI7amxBYTiu1ZBEWoXgtApGREFhWkliGf0o
jzLwcDNftL1qylMVJASJ+YQvNyGkfxBXav2oVEhVdG59R44+vt4OFqa0/dCpotta
uafpxagvn1kG0qVdd8GWJpV2e/RgUPXC2uQW3/9ksbOHrXEvrB7rrUZ1dBYGmZyh
yu4g9LKg2UYY0YIQInKKMvpDe+r0cCgURK1Lo1lZnTpfh19t175xvEVcY5TFkd5l
S5UfHEAEWOBnwKpwX92YWKDZVbVNg4AYJTChUcNj7h9Gwp0poRfIIdn6HEdc6NI+
LMVeAWI4/e8cfI4TpV3G3v/yP24pV59fqt/kx5b4CoMw+5KhCY9MHs2UvXlySn0W
Y2jUJP6eORLsGY+oUo9MZh65bE3O2nU+hJP0Y+DHrtqwE462OyPTKN5hA5Ii
-----END CERTIFICATE-----
"""

WINDOWS = [("1990-01-01", "2001-12-31"), ("2002-01-01", "2013-12-31"), ("2014-01-01", None)]


def main():
    from ops_report import report
    from sealed_report import seal
    from managed_secret import managed_secret
    import boto3
    import ar_universe as U
    s3 = boto3.client("s3", region_name="us-east-1")
    key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))

    def get(k):
        raw = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

    def web(url):
        for n in range(4):
            try:
                with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"}), timeout=60) as z:
                    return json.loads(z.read())
            except Exception:  # noqa: BLE001
                time.sleep(3 * (n + 1))
        return None

    with report(NAME) as r:
        funds = [a[0] for a in U.ASSETS if not (a[0] in U.PRICE_ONLY or a[0].startswith("^"))]
        st = get("sharadar-bank/_state.json")
        r.log("reload marks: %s" % {k: v.get("at") for k, v in (st.get("history") or {}).items() if isinstance(v, dict)})
        theirs = {}
        for x in get("sharadar-bank/actions.json.gz")["rows"]:
            if x[2] in funds and x[1] in ("dividend", "spinoffdividend", "split") and isinstance(x[4], (int, float)):
                theirs.setdefault(x[2], []).append((x[0], x[1], x[4]))

        def one(t):
            y = web("https://query1.finance.yahoo.com/v8/finance/chart/%s?period1=725846400&period2=%d&interval=1mo&events=div%%2Csplit" % (t, time.time()))
            q = ((y or {}).get("chart") or {}).get("result") or [{}]
            div = [(time.strftime("%Y-%m-%d", time.gmtime(z["date"])), z["amount"]) for z in ((q[0].get("events") or {}).get("dividends") or {}).values()]
            f = web("https://financialmodelingprep.com/stable/dividends?symbol=%s&limit=1000&apikey=%s" % (t, key)) or []
            return t, {"yahoo": sorted(div), "fmp": sorted((x["date"][:10], x.get("dividend"), x.get("adjDividend")) for x in f), "sharadar": sorted(theirs.get(t, []))}
        with ThreadPoolExecutor(4) as ex:
            res = dict(ex.map(one, funds))
        r.log("funds %d, with a Yahoo list %d, payouts %s" % (len(res), len([1 for v in res.values() if v["yahoo"]]), {k: sum(len(v[k]) for v in res.values()) for k in ("yahoo", "fmp", "sharadar")}))
        (ROOT / "aws/ops/reports/latest/ops_19626_sealed.md").write_text(seal(base64.b64encode(gzip.compress(json.dumps({"docs": res, "shots": {}}).encode())).decode(), CERT))


if __name__ == "__main__":
    main()
