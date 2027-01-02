"""ops 19202 - counts what Khalid's notes speak of, once more over all of them (scripts/khalid_ind/comb.py; Khalid 2026-12-28 18:25 UTC "Read my notes
again and again and again to see if there any more you can build"). Read only. Only counts beside public names leave the machine's memory, sealed
for the session that asked; no text of a note is printed, saved or sent."""
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared", "scripts/khalid_ind"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
from sealed_report import seal  # noqa: E402
import boto3  # noqa: E402
import urllib.request  # noqa: E402

CERT = """-----BEGIN CERTIFICATE-----
MIIEITCCAomgAwIBAgIUaqdOf+B7eH3tJBpRfWrMVx5nU+QwDQYJKoZIhvcNAQEL
BQAwIDEeMBwGA1UEAwwVb3BzLXNlYWxlZC1raGFsaWQtaW5kMB4XDTI2MTIyODE2
MDIxM1oXDTI3MDIwNjE2MDIxM1owIDEeMBwGA1UEAwwVb3BzLXNlYWxlZC1raGFs
aWQtaW5kMIIBojANBgkqhkiG9w0BAQEFAAOCAY8AMIIBigKCAYEA8+bMeLAKTZmn
HhSasTBTCUQsyE6ChgQpth7mLWZuMaOqE1jPKqbxaHyodZ+A0U1cQj6oayaP3H11
VgLAK0DJtchxAycBa6V/tYdGvB3X4DBPGxflAUQ7oa/wHbujyekWpx33Wz2+fTyq
T7Qbd2tSK/1XxK4IyGCnbjYv9G0wJAcAJ1duQXKt3NJdgRXu8sl0AxLTcETZXG6p
e3szerQde4L2PUMFTzZjnU9TRplFM6vrUzon2dipfgefD5ZVVmy8W6DksmsoZyJ4
Noka/o+imguHtMiGjEUWDNdR9NOb1UEEk9eJYA34AALPVxH9m2KXAMXKVoX8KP31
EKquyFQ9gsCFEJwOHE6y2JgJyZvAaeIJcJQSeRILMOPinenmn5VJb0jjLBqFmqzq
YWTQG1tXfg59evnx95DzJskq4hntAubzFEy0ROFKlbOp1Tc+Aa/0W44K2KY5wmii
b6U25zUJzhfw0ZkXIdSentdwwIQEMUkbI74jL5TGz3T3kolxMYmxAgMBAAGjUzBR
MB0GA1UdDgQWBBSrabu3PKXazVucoj4b1QdgVQPEJTAfBgNVHSMEGDAWgBSrabu3
PKXazVucoj4b1QdgVQPEJTAPBgNVHRMBAf8EBTADAQH/MA0GCSqGSIb3DQEBCwUA
A4IBgQCKys7FY55Xnrx+ujdPoRkZ5R2GZlkzjrZxNLn6FboxhoEMiBIhatdcm/fB
jIYeGS55OZoFSlizK5ueD4lChtgZ5OC2aRGryiVXveb3ZDas0IMFGsiQkaEPezlb
Druhb5uyFY/fsjPyeJr64iyatOUxfr/2Fn0+9LNdILDb8rKwD5aWTXPbFD5CinGl
Bjn4lfJNthqqaE9WudqPfIHQcI2MOiHIAcM1Cu2T/n7AvOk0OyqI+tYaMZIWhI/v
mVzzzs6plHO+ukqTTBfhw6NXrVrJYBOIljDJj653qBUaLj+ViKJ6KeGu5Dy9ok/7
DgfnKwP6a6b/j7BIOacsmpz+m0yxuBPg+T7X2/zxacb+RJfk1KgETxp2ICnYkcSi
5p4KeRIAS8fDHQXMtkjEIUglO0+fAPnMDzsMslFwFq8ff0lmOf4qPtcyUw6RhYIv
O933FjihYb2Qt2v4XvPcfRy0nB5moSRAUxMdwT4kEesASP0pGbsa4xkOXeSICSC6
o/ysRLA=
-----END CERTIFICATE-----
"""
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev/brain?sync=1&uid=brain-930ffa48-60a1-4b11-8726-8848d1b827f9"


def private(key):
    try:
        b = boto3.client("s3", region_name="us-east-1").get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    except Exception as ex:  # noqa: BLE001
        return {"missing": type(ex).__name__}


BUCKET = "justhodl-ai-857687956942"

with report("ops_19202_khalid_notes_counted") as r:
    try:
        import comb
        import jh_pass
        t0 = time.time()
        tok = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/api-admin/token", WithDecryption=True)["Parameter"]["Value"]
        h = dict(jh_pass.headers(PROXY) or {}, **{"User-Agent": "justhodl-ops", "Accept": "application/json", "X-JH-Service-Token": tok})
        with urllib.request.urlopen(urllib.request.Request(PROXY, headers=h), timeout=120) as q:
            ns = [n for n in json.loads(q.read()).get("notes") or [] if isinstance(n, dict)]
        rows = [(str(n.get("id")), "video" if str(n.get("kind") or n.get("type") or n.get("source") or "").lower() in ("youtube", "video", "transcript") else "note", str(n.get("text") or "")) for n in ns]
        out = {"counts": comb.tell(comb.comb(rows))}
        ids = private("market-ai/brain/ideas.json")
        out["pattern"] = {"rules": ids.get("rules"), "read": ids.get("read"), "missing": ids.get("missing")}
        links = private("market-ai/brain/links.json")
        got = {}                                     # what the free local model has read so far, note by note: ideas in fixed names
        for i in range(8):
            for k, v in (private("market-ai/brain/parts/%d.json" % i).get("notes") or {}).items():
                got[k] = v
        out["links"] = {"sums": links.get("sums"), "missing": links.get("missing"), "links": [{k: a.get(k) for k in ("key", "n", "videos", "lack")} for a in links.get("links") or []]}
        z = {}
        for v in got.values():
            for k in v[2]:
                z[k] = z.get(k, 0) + 1
        out["so_far"] = {"notes": len(got), "words": sum(v[4] for v in got.values()), "off": sum(v[1] == "off" for v in got.values()), "with": sum(bool(v[2]) for v in got.values()), "ideas": sorted(z.items(), key=lambda a: -a[1])}
        sealed = seal(json.dumps(out), CERT)
    except Exception as ex:  # noqa: BLE001   (an error's own text could hold a note)
        r.fail("stopped: " + type(ex).__name__)
        sys.exit(1)
    r.lines.append("<!-- SEALED")
    r.lines.append(sealed if isinstance(sealed, str) else sealed.decode())
    r.lines.append("SEALED-END -->")
    r.kv(notes=len(rows), seconds=round(time.time() - t0))
    r.ok("counted")
