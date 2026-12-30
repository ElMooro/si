"""ops 19300 - read-only: what the S&P 500 drop box on the chart can draw (Khalid, 2026-12-30: "add more sp 500 indicator to my
chart under a drop box sp500 also add ccc semi worst indicator there and financial conditions indicator and us treasuries total
fails to deliver and fails to receive and any n plumbing and risk indicator there").

Reads documents other engines already publish and the series route the chart already uses; says for each how far back it goes and
how new it is (dates and counts only, in the clear), and hands the readings to the session sealed, for the page's test and its
record against the S&P 500. Writes nothing, starts nothing."""
import base64
import gzip
import json
import sys
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
import jh_pass  # noqa: E402,F401  (the site's sign-in door, for the data proxy)
from sealed_report import seal  # noqa: E402

CERT = """-----BEGIN CERTIFICATE-----
MIIEGzCCAoOgAwIBAgIUByJa8VW4Mc9FqcTpUUGttxWKLwcwDQYJKoZIhvcNAQEL
BQAwHTEbMBkGA1UEAwwSb3BzLXNlYWxlZC1zcHgtYm94MB4XDTI2MTIzMDE1Mjcw
M1oXDTI3MDIwODE1MjcwM1owHTEbMBkGA1UEAwwSb3BzLXNlYWxlZC1zcHgtYm94
MIIBojANBgkqhkiG9w0BAQEFAAOCAY8AMIIBigKCAYEA1XOY4MOXTyXgAu7mD1IT
ZfZa18P2bwMc4fURDId0mieBTAUwDn4b+SeLAKRb6vJqWfEKW85YrUZcvkj3iktL
tbikehzsJ3t2ddHmkS56KeXDaP8dJk1fgFZ/kU6LSvn+sr6orkjGQYLXy0UWmzTc
90SlCyVyCLUAajHJY/G5qPIiVv8ENoxHQqEjdxmFgd4/aahDzlGgrrDJ+d7/FxXJ
4k60H5Vi4IbND9DpMLDfYPnF1wocJ4RBzOpT7fR3yPg6MN/4EGrdFa9OM1Kw66qv
Ymn1sBTrMuqR6I03fIAhWKzIFD5f9etb769i4KfzRsDvHqCxYVjUoqgCzaDTUCsu
k6wyNedH0EDbpc6JaM8M+4yxlOsHSIHmaD5IqVpaSRwfyDwDZIT629q9hyl2Ezc3
SBtHaHuqdPoXs2lPzYBWUu11Xk5nKpacILukQuAJn0TrlAjFZu12hI/3OhN54pU6
YJfI6Qfj50bNBozzgdWSuTeVi0EwkF2Rg07mvg5zAzqrAgMBAAGjUzBRMB0GA1Ud
DgQWBBQ1ceKtYuEKawCy6fLzodxbdfFqjzAfBgNVHSMEGDAWgBQ1ceKtYuEKawCy
6fLzodxbdfFqjzAPBgNVHRMBAf8EBTADAQH/MA0GCSqGSIb3DQEBCwUAA4IBgQBT
qzYUsHpGtz//yMJ2qWJXoR9zjMSxPjInRYN33U4JBl1l9Piz7qfkHypREmn+WD5F
jLq8eU5DS3msuQfTBHtpYQ+/cRWAFG4A5eFMZNhvy+5cwkfn9+DRyVtxn79wbVzY
RQTLU+MCzHnPjs1ZxK5GxM8eCor5U4bNKvlq7n4cPp+20rWdGKW7zAEc3CL89c+y
8qlly/tlG62bmbVUpgOgoOb1y2KKMbj94+M9fa4WgfbCzLNuxKUyUziOSd+1F7xK
KWUxyyfGiUaBxU399vvXsXdsNwEyngKBzehx4lSzUQFZuLfrleCko2iUdu9EJ/P6
7Cc3Z2E1aFw7LBXFrdfLphQqoCC34QN4ezwkImNtvxSSn01NflkaQb5PFCG0kWW7
uOlATLxjdqfdXS6jRwf1p1VsjzVDgiRt2iQhp9jEfNmN30QUUl+91YHSkJ2aMPJV
iXhSs+CRVDPtNujZRNAL8nyJ1zoACG8VsScTdEZugvXYz+zkd6UBwGmmROe/ifY=
-----END CERTIFICATE-----
"""
PX = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36"}
DOCS = ["data/earnings-growth/history.json", "data/earnings-growth.json", "data/plumbing-gauges.json", "data/fails-to-deliver/dealers.json",
        "data/crisis-scorecard-history.json", "data/crisis-scorecard.json", "data/alarm-board-history.json", "data/alarm-board.json",
        "data/regime-verdict/history.json", "data/quant-tools/history.json", "data/sp500-breadth.json", "data/repo-lab/history.json",
        "data/value-bands/sp500.json", "data/financial-conditions.json", "data/liquidity-history.json"]
SERIES = ["NFCI", "ANFCI", "NFCIRISK", "NFCICREDIT", "NFCILEVERAGE", "STLFSI4", "KCFSI", "OFRFSI", "VIXCLS", "BAMLH0A3HYCSYTW", "BAMLH0A0HYM2SYTW", "BAMLH0A3HYC", "BAMLH0A0HYM2",
          "WRESBAL", "RRPONTSYD", "SOFR", "DGS10"]
YAHOO = ["^GSPC", "RSP", "SPY", "^VIX", "^SKEW"]


def get(u, timeout=90):
    try:
        with urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=timeout) as h:
            return h.status, h.read()
    except Exception as e:  # noqa: BLE001
        return getattr(e, "code", 0), type(e).__name__.encode()


def shape(x, depth=0):
    if isinstance(x, dict):
        return {k: shape(v, depth + 1) if depth < 2 else type(v).__name__ for k, v in list(x.items())[:40]}
    if isinstance(x, list):
        return "list %d %s" % (len(x), type(x[0]).__name__ if x else "")
    return type(x).__name__


def main():
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    out = {"docs": {}, "shapes": {}, "series": {}, "yahoo": {}}
    with report("ops_19300_spx_box_inputs") as r:
        for k in DOCS:
            try:
                o = s3.get_object(Bucket="justhodl-dashboard-live", Key=k)
                b = o["Body"].read()
                b = gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
                d = json.loads(b)
                r.log("doc %s: %d KB, written %s" % (k, len(b) // 1024, o["LastModified"].strftime("%Y-%m-%d %H:%M")))
                out["shapes"][k] = shape(d)
                if k not in ("data/quant-tools/history.json", "data/sp500-breadth.json", "data/repo-lab/history.json") and len(b) < 6_000_000:
                    if k.endswith("plumbing-gauges.json"):
                        for g in d["gauges"]:
                            for f in ("level", "normal", "alarms", "episodes"):
                                g.pop(f, None)
                    out["docs"][k] = d
            except Exception as e:  # noqa: BLE001
                r.log("doc %s: %s" % (k, type(e).__name__))
        for s in SERIES:
            st, b = get(PX + "/series?id=fred:" + s)
            try:
                d = json.loads(b)
                o = [x for x in d.get("obs") or [] if x[1] is not None]
                out["series"][s] = o
                r.log("series %s: HTTP %s, %d readings, %s to %s, keys %s" % (s, st, len(o), o[0][0] if o else "-", o[-1][0] if o else "-", ",".join(list(d)[:8])))
            except Exception as e:  # noqa: BLE001
                r.log("series %s: HTTP %s %s" % (s, st, type(e).__name__))
        for s in YAHOO:
            st, b = get(PX + "/yf-ohlc?symbol=" + urllib.request.quote(s) + "&range=max&interval=1d")
            try:
                d = json.loads(b)
                rows = d.get("bars") or d.get("rows") or d.get("ohlc") or d.get("data") or d
                out["yahoo"][s] = rows if isinstance(rows, list) else shape(d)
                r.log("yahoo %s: HTTP %s, %s, keys %s" % (s, st, len(rows), ",".join(list(d)[:8]) if isinstance(d, dict) else "list"))
            except Exception as e:  # noqa: BLE001
                r.log("yahoo %s: HTTP %s %s" % (s, st, type(e).__name__))
        z = base64.b64encode(gzip.compress(json.dumps(out, separators=(",", ":"), default=str).encode(), 9)).decode()
        r.lines.append("<!-- SEALED")
        r.lines.append(seal(z, CERT))
        r.lines.append("SEALED-END -->")
        r.log("sealed %d KB" % (len(z) // 1024))


if __name__ == "__main__":
    main()
