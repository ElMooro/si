#!/usr/bin/env python3
"""ops 19625 - read only: why asset-returns-bank makes some funds look better than they were, and which.  For every fund in it: the bank's line, FMP's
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
NAME, BUCKET = "ops_19625_asset_returns_payouts", "justhodl-dashboard-live"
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


def line(px, pay):
    """a line that grows with price and payouts, from sorted [(day, split-adjusted close)] and {day: payout in today's shares}"""
    v, out, prev, due, days, at = 1.0, [], None, 0.0, sorted(pay), 0
    for d, p in px:
        while at < len(days) and days[at] <= d:
            due += pay[days[at]]
            at += 1
        if prev:
            v *= (p + due) / prev
        due, prev = 0.0, p
        out.append((d, v))
    return out


def months(rows):
    out = {}
    for d, v in rows:
        out[d[:7]] = v
    ks = sorted(out)
    return {b: 100 * (out[b] / out[a] - 1) for a, b in zip(ks, ks[1:])}


def main():
    from ops_report import report
    from sealed_report import seal
    from managed_secret import managed_secret
    import boto3
    from botocore.config import Config
    import ar_universe as U
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=40))
    key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))

    def get(k):
        raw = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

    def fmp(path, **q):
        for n in range(3):
            try:
                with urllib.request.urlopen("https://financialmodelingprep.com/stable/%s?%s" % (path, urllib.parse.urlencode(dict(q, apikey=key))), timeout=60) as z:
                    d = json.loads(z.read())
                    return d if isinstance(d, list) else []
            except Exception:  # noqa: BLE001
                time.sleep(2 * (n + 1))
        return []

    with report(NAME) as r:
        funds = [a[0] for a in U.ASSETS if not (a[0] in U.PRICE_ONLY or a[0].startswith("^"))]
        acts, sfp = get("sharadar-bank/actions.json.gz")["rows"], get("sharadar-bank/m/sfp.json.gz")["t"]
        theirs, cut = {}, {}
        for x in acts:
            if x[2] in funds and isinstance(x[4], (int, float)) and x[4] > 0:
                if x[1] in ("dividend", "spinoffdividend"):
                    theirs.setdefault(x[2], {})
                    theirs[x[2]][x[0]] = theirs[x[2]].get(x[0], 0) + x[4]
                elif x[1] == "split":
                    cut.setdefault(x[2], []).append((x[0], x[4]))

        def one(t):
            bank = get("asset-returns-bank/%s.json.gz" % t)
            px, adj = {}, {}
            for a, b in WINDOWS:
                w = {"symbol": t, "from": a, **({"to": b} if b else {})}
                px.update({x["date"][:10]: float(x["price"]) for x in fmp("historical-price-eod/light", **w) if x.get("price")})
                adj.update({x["date"][:10]: float(x["adjClose"]) for x in fmp("historical-price-eod/dividend-adjusted", **w) if x.get("adjClose")})
            dv, sp = fmp("dividends", symbol=t, limit=1000), fmp("splits", symbol=t, limit=1000)
            sp = [(x["date"][:10], x["numerator"] / x["denominator"]) for x in sp if x.get("numerator") and x.get("denominator")]
            asadj, bysplit = {}, {}
            for x in dv:
                d = x["date"][:10]
                asadj[d] = float(x.get("adjDividend") or 0)
                v = float(x.get("dividend") or 0)
                for day, f in sp:
                    v = v / f if day > d else v
                bysplit[d] = v
            q = sfp.get(t) or {}
            ks = sorted(k for k in q if q[k][1])
            truth = {b: 100 * (q[b][1] / q[a][1] - 1) for a, b in zip(ks, ks[1:])}
            p = sorted(px.items())
            lines = {"bank": [(x[0][:10], x[1]) for x in bank["rows"]], "fmp_adj": sorted(adj.items()), "as_adjusted": line(p, asadj), "by_splits": line(p, bysplit), "sharadar_pay": line(p, theirs.get(t, {}))}
            out = {"basis": bank["basis"], "splits": sp, "their_splits": cut.get(t, []), "first": bank["rows"][0][0], "n_pay": [len(asadj), len(theirs.get(t, {}))], "last_pay": sorted(asadj.items())[-3:], "their_last": sorted(theirs.get(t, {}).items())[-3:], "cmp": {}}
            for k, l in lines.items():
                m = months(l)
                both = [z for z in m if z in truth and z >= "1998-02"]
                far = [(z, round(m[z] - truth[z], 2)) for z in both if abs(m[z] - truth[z]) > .1]
                g = 1.0
                for z in both:
                    g *= (1 + m[z] / 100) / (1 + truth[z] / 100)
                out["cmp"][k] = {"n": len(both), "off": len(far), "yearly": round(100 * (g ** (12 / max(1, len(both))) - 1), 3), "far": sorted(far, key=lambda x: -abs(x[1]))[:6]}
            b, a = dict(lines["bank"]), adj
            days = sorted(set(b) & set(a))
            steps = [(y, round(1e4 * ((b[y] / b[x]) / (a[y] / a[x]) - 1), 1)) for x, y in zip(days, days[1:])]
            out["steps"] = [z for z in steps if abs(z[1]) > 1.5]
            return t, out
        with ThreadPoolExecutor(6) as ex:
            res = dict(ex.map(one, funds))
        for k in ("bank", "fmp_adj", "as_adjusted", "by_splits", "sharadar_pay"):
            r.log("%s: %d funds, %d more than 0.1 points a year from the second source, %d with 6 or more months off" % (k, len(res), len([1 for v in res.values() if abs(v["cmp"][k]["yearly"]) > .1]), len([1 for v in res.values() if v["cmp"][k]["off"] >= 6])))
        r.log("funds whose bank line has steps that FMP's own line of today doesn't: %d" % len([1 for v in res.values() if v["steps"]]))
        (ROOT / "aws/ops/reports/latest/ops_19625_sealed.md").write_text(seal(base64.b64encode(gzip.compress(json.dumps({"docs": res, "shots": {}}).encode())).decode(), CERT))


if __name__ == "__main__":
    main()
