"""ops 17011 - READ-ONLY, before the last nine pages are folded (Khalid 2026-12-28 14:15 UTC: "Fold the 9"): what he saved on
the portfolio manager page (sealed: only this task can read it) and how fresh the documents behind the nine pages are."""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
CERT = """-----BEGIN CERTIFICATE-----
MIIEDTCCAnWgAwIBAgIUDpIrf0j5xyDrtAhr0jeguVNHVDkwDQYJKoZIhvcNAQEL
BQAwFjEUMBIGA1UEAwwLZm9sZC1zZWFsZWQwHhcNMjYxMjI4MTQxNzE1WhcNMjcw
MTE3MTQxNzE1WjAWMRQwEgYDVQQDDAtmb2xkLXNlYWxlZDCCAaIwDQYJKoZIhvcN
AQEBBQADggGPADCCAYoCggGBAPV6nfPcGZP2uOL3IHMaTl26EPKLOgSZ95GR9vRI
e9DhqGi19FV8tqEi/+ELA7jl+FRZ+bCn/BmmzVcBy+GB4m1zxmR1OTJI8JHdxWvL
t2uSPOOfw1DLKDIVLL3cJfWxC58f8HOI83r65jMDyAafx6w+5G/NWPu7Jm6aTwr4
L2r9eCZSdVHlziNL7RGxJSrKqb3ScQRP+/kmZOaYNOGtT/GFzncWowrHx9jhmcrl
bgBZiXDbuFdPkit/pX0HaO8V+x8JU8nBAcpm3YNwlvvbZaba4QykMXk1g7hQNiVX
51rBXJ1vFk+4Ry2ionpd8Kl/jGSQMIGCUOvh3QmFykI3pJ88kIJQM4/eavUZvPG4
MsPiH4FGhb0+74on9P/e6iu5P6/nIxJ03WOj7UEgLOrYRxDJJ3ZSDlAhAWV/ESdj
NuIHd+cNyQf7RiHxh4byK5UPVNxz85NIu/P7J4RfacFQT2muJtBsa8+KXEv5Oerh
Xj0KZLQX/qLUD8HCeIeAqTcwJwIDAQABo1MwUTAdBgNVHQ4EFgQUTWnqedgq7Mpw
6ePDKW7/8Es0+SMwHwYDVR0jBBgwFoAUTWnqedgq7Mpw6ePDKW7/8Es0+SMwDwYD
VR0TAQH/BAUwAwEB/zANBgkqhkiG9w0BAQsFAAOCAYEASAH0lK1aR1Lnlne4mPvW
ErLJ9FVAix58IvUnD6ixOAsVnFqZDOMqJ9DAChNrC64Zo7haqxAb8Y80/AfdgxVn
Yp+xqniVvrbUVOBfbtLl1jV5W4APfv/ItCmMlRheOETSr9Hm9nOu2IxyTOzo9izF
ZKwW+22FHa5fMJ800avkbn9NHBaz+L0Bmxr/JJC61k/JnHF6IOz7XpV0QFg0fnCP
UlTqV2r2tkjju7nuNpEkwgoYDk8EniUPoFdfFB2QX2Wm3aWEWk+IykeGroieIX4/
tYdnJ8/MTOC4312CzpqH0KTK+1I6go0qi/Ch2JX+k/NuJjTBR0YA3mL/LiuIMF5X
vM1cNjY1OsPI8J6QzAP9Pb1HMtDPU/PAdL3zR27SQW9TnPyC7lh1htY4MRtSjPqP
8Pv8gxksybBezJuF1hW0C6lvIVEr/0FQvbLmnKrQ2O+IAI9zcjq5bNon1YJhTdZa
1BEzHRmdLQI0aWQINGMsrCF6ZyBLUbz0aIOOj6rOSywO
-----END CERTIFICATE-----
"""
PAGES = ["digest-trends", "calls", "compass", "share-flows", "my-portfolio", "portfolio-manager", "portfolio", "portfolio/index", "alpha-atlas"]


def main():
    import boto3
    from ops_report import report
    import sealed_report
    s3 = boto3.client("s3", region_name="us-east-1")
    text = (ROOT / "jh-engine-pages.js").read_text()
    with report("ops_17011_nine_pages_before_folding") as r:
        r.heading("ops 17011 - before the last nine pages are folded (read only)")
        rows, key = [], None
        t = boto3.client("dynamodb", region_name="us-east-1")
        while True:
            a = t.scan(TableName="justhodl-portfolio", **({"ExclusiveStartKey": key} if key else {}))
            rows += a["Items"]
            key = a.get("LastEvaluatedKey")
            if not key:
                break
        r.log("the saved book was read")
        r.log("SEALED\n" + sealed_report.seal(json.dumps(rows), CERT))
        import re
        now = datetime.now(timezone.utc)
        for p in PAGES:
            m = re.search(r'"%s\.html":(\[\[.*?\]\])' % re.escape(p), text)
            for k, eng, *_ in (json.loads(m.group(1)) if m else []):
                try:
                    h = s3.head_object(Bucket="justhodl-dashboard-live", Key=k)
                    r.log("%s | %s | %s | %.1f days old | %d KB" % (p, k, eng, (now - h["LastModified"]).total_seconds() / 86400, h["ContentLength"] // 1024))
                except Exception as ex:  # noqa: BLE001
                    r.log("%s | %s | %s | %s" % (p, k, eng, type(ex).__name__))


if __name__ == "__main__":
    main()
