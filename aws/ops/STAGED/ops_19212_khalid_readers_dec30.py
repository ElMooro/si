"""ops 19212 - what the two slower readings of Khalid's notes found, in the readers' own fixed names (never a note's words), for the daily pass over
his notes. Read only. Counts in the open, the ideas sealed to the working session, because this report can be read by anyone."""
from pathlib import Path
from collections import Counter
from datetime import datetime, timezone
import json
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[3]
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--require-hashes", "--only-binary=:all:", "-r", str(ROOT / "scripts/market_ai/requirements.txt")], check=True)
sys.path[:0] = [str(ROOT / "aws/ops"), str(ROOT / "aws/ops/checks"), str(ROOT / "aws/shared"), str(ROOT / "scripts/khalid_ind"), str(ROOT / "scripts/market_ai")]
from ops_report import report  # noqa: E402
from sealed_report import seal  # noqa: E402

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

with report("ops_19212_khalid_readers_dec30") as r:
    import load as L
    import absorb as AB
    doc = {}
    d = L.private("khalid-ind/lens.json")
    doc["signs"], doc["signs_videos"] = d.get("signs"), d.get("signs_videos")
    r.log("signs: read %s, with one %s, different %s; videos' %s; at %s" % (d.get("read"), d.get("with"), len(d.get("signs") or []), len(d.get("signs_videos") or []), d.get("at")))
    import store as S
    k = S.get("market-ai/brain/links.json", S.PRIVATE) or {}
    rows = k.get("links") or k.get("rows") or (k if isinstance(k, list) else [])
    r.log("causes: %d ideas, keys of the file %s, of a row %s" % (len(rows), sorted(k)[:20] if isinstance(k, dict) else "-", sorted(rows[0]) if rows else "-"))
    doc["links"] = [[x.get("key"), x.get("n"), x.get("videos") or x.get("nv"), (x.get("rule") or {}).get("expr"), (x.get("rule") or {}).get("target"), (x.get("rule") or {}).get("dir")] for x in rows]
    st = L.private("khalid-ind/state.json")
    doc["tries"] = [[t.get("key"), t.get("on"), t.get("late")] for t in st.get("tries") or []]
    doc["state_keys"] = {a: (len(b) if hasattr(b, "__len__") else b) for a, b in st.items()}
    mat, why = AB.material()
    day = lambda ms: datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%m-%d %H")  # noqa: E731
    r.log("notes %d; written since Dec 29 00 UTC: %s %s" % (len(mat), dict(sorted(Counter((m[2], day(m[5])) for m in mat if m[5] > 1798502400000).items())) if mat and len(mat[0]) > 5 else "-", why))
    sealed = seal(json.dumps(doc), CERT)
    r.lines.append("<!-- SEALED")
    r.lines.append(sealed if isinstance(sealed, str) else sealed.decode())
    r.lines.append("SEALED-END -->")
    r.ok("read")
