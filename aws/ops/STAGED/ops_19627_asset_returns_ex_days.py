#!/usr/bin/env python3
"""ops 19627 - read only: did a fund's price fall by the disputed payout on its day?  Before it: why asset-returns-bank makes some funds look better than they were, and which.  For every fund in it: the bank's line, FMP's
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
NAME, BUCKET = "ops_19627_asset_returns_ex_days", "justhodl-dashboard-live"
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


PAIRS = (("DIA", "^DJI", ("2001-01-19", "2002-09-20", "2004-09-17", "2004-11-15", "2005-07-15", "2005-08-19", "2005-09-16", "2006-07-21", "2006-08-18", "2006-09-15", "2012-01-03")),
         ("IEF", "TLT", ("2003-12-16", "2003-12-01")), ("LQD", "TLT", ("2003-12-16",)), ("SHY", "TLT", ("2003-12-16",)), ("IEF", "SHY", ("2003-12-16",)), ("LQD", "AGG", ("2003-12-16",)),
         ("EWJ", "SPY", ("2000-12-20", "1998-12-22")), ("EWJ", "^N225", ("2000-12-20", "1998-12-22")), ("VGK", "EFA", ("2005-12-27", "2005-12-23", "2005-12-28")), ("BIL", "SHY", ("2008-12-29",)), ("VLUE", "SPY", ("2015-12-24",)))


def main():
    from ops_report import report
    from sealed_report import seal
    from managed_secret import managed_secret
    key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    seen = {}

    def px(t, d):
        y = d[:4]
        if (t, y) not in seen:
            q = urllib.parse.urlencode({"symbol": t, "from": y + "-01-01", "to": "%d-01-10" % (int(y) + 1), "apikey": key})
            with urllib.request.urlopen("https://financialmodelingprep.com/stable/historical-price-eod/light?" + q, timeout=60) as z:
                seen[(t, y)] = {x["date"][:10]: float(x["price"]) for x in json.loads(z.read())}
        return seen[(t, y)]

    out = []
    with report(NAME) as r:
        for t, i, ds in PAIRS:
            for d in ds:
                a, b = px(t, d), px(i, d)
                k = sorted(x for x in a if x in b)
                if d in k and k.index(d) >= 2:
                    n = k.index(d)
                    w = k[max(0, n - 3):n + 4]
                    out.append((t, i, d, a[d], round(a[k[n - 1]] * b[d] / b[k[n - 1]] - a[d], 4), [(x, a[x], b[x]) for x in w]))
        r.log("%d days read" % len(out))
        (ROOT / "aws/ops/reports/latest/ops_19627_sealed.md").write_text(seal(base64.b64encode(gzip.compress(json.dumps({"docs": out, "shots": {}}).encode())).decode(), CERT))


if __name__ == "__main__":
    main()
