#!/usr/bin/env python3
"""brain_look - is the reader's list of ideas sound? Counts in the open; the ideas themselves (fixed names, never a note's words) encrypted
to the working session, because this log can be read by anyone."""
from collections import Counter
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts/market_ai"), str(ROOT / "aws/ops/checks")]
import absorb as A  # noqa: E402
import bc_expr as X  # noqa: E402
import ideas as I  # noqa: E402
import reader as R  # noqa: E402
import store as S  # noqa: E402
import sealed_report  # noqa: E402

CERT = """-----BEGIN CERTIFICATE-----
MIIECzCCAnOgAwIBAgIURMtfZrNMNBZyEX2R3gK6lIoFma8wDQYJKoZIhvcNAQEL
BQAwFTETMBEGA1UEAwwKYnJhaW4tbG9vazAeFw0yNjEyMjgxNjM2NDhaFw0yNzAy
MjYxNjM2NDhaMBUxEzARBgNVBAMMCmJyYWluLWxvb2swggGiMA0GCSqGSIb3DQEB
AQUAA4IBjwAwggGKAoIBgQChDr/9pttogFAOyHSuViDA4wFklTeEYtsCHeVQR6nN
/A47XdKH/yvlXawVeTgh9zlCHsj1REK38gaiWCWKCo+Jyk40NLj2fiKRLE3/thWM
1MDheL1BFqejUwApyETw7NxcjDDX51uO6SEHqqjfxWOQhGB7I3CvxyulJHGZCRdb
1juNYiAFssNQzLFKVViR/86RMyxxHSHUg/4YDg4VK2TyR7Yc46R1JIJFwjN/jqkU
G/VPRIJY4Z5yO0BlMwQY3stM6d8eWfYkQuQAYhbrLPOdQ3l5uez5b0xcZoICxmEd
yz9Zc41WjdlgVgupPHiMIiSSWNzPrizOQDr/z6Enu2al++fh3sPqGBiTRHyMTzuY
PqgmrIj4YLhJkEZ9K+Dt7GXLOrdK4JErwM4gi2ijFFtoV1zRb2xyttgg+rmb5657
9G77P/8jp+P0j4A/rNITInTUXG2n0BYUsy/zZbKSmp78FrB8bh/oNhKsWwYZshcW
063it64m1vyQf+2H4RwRfgUCAwEAAaNTMFEwHQYDVR0OBBYEFJJy8XAWI2liI5Ys
KhDpImHH4/JWMB8GA1UdIwQYMBaAFJJy8XAWI2liI5YsKhDpImHH4/JWMA8GA1Ud
EwEB/wQFMAMBAf8wDQYJKoZIhvcNAQELBQADggGBAGfes9Wb7HlGK5OFoUe3FaL6
6nvTBj8lOVmLUM+5PwcZXpEtiZvFkYkbGlmJi61DQvlhmnqnSB7+rHjnA0tNJ6DN
SF/6oyEjbX9u1Y92ssZOlowOITnESWWHHfDRQjWtNZdL9G6hK+fHIrLWiIkbpEzc
LN7FPIzPhD9szYjeBH4PZAeS/31Gtj4ZoBeum8ZEfyMNwwKM3lpT2HVF1zVtzkBT
Gt+DirMION4y/DA89JYOfxPndS/xrsxg9PiI169I8mUA0eUijfATsPwvVYLZ8gvb
hcd5AsEMzMXeztPI1P7yF3BLFWPZxWxm6wbNorUjm7xWG42b1VnOfYqobdUDrJOo
X90dlC3F+kRT1c87eUDk5Dfo1fjo422Yh1GtKGhoV8jBizPoE1UHmAYNXRwelToo
GKGiciImuLXEF7A4vEXekJopxoc43Pd5wS+LNoy16bWyNqfM7ayHsd1d3n5K+HLU
55+WSrl8WQEd30hB/x/G03rhuk+rdPEn04HspP9r3g==
-----END CERTIFICATE-----
"""
mat, _ = A.material()
notes = dict((S.get(A.STATE, S.PRIVATE) or {}).get("notes") or {})
for i in range(8):
    p = S.get(A.PART % i, S.PRIVATE) or {}
    print("machine", i, "notes", len(p.get("notes") or {}), p.get("at"))
    notes.update(p.get("notes") or {})
now = {m[0]: m for m in mat}
notes = {k: v for k, v in notes.items() if k in now and now[k][4] == v[0]}
ls = A.links_of(notes, {m[0]: m[3] for m in mat})
s = A.sums(notes, ls, {m[0]: m[2] for m in mat})
print({k: v for k, v in s.items() if k != "lack"})
same = other = silent = more = 0                                          # against the pattern reader, on the notes where it found something
for k, v in notes.items():
    old = I.market_ideas(now[k][3])
    if not old:
        more += v[1] == A.IDEAS
        continue
    new = [r for r in (A.K.rule([tuple(c) for c in x[0][0]], x[0][1]) for x in (R.parse(i) for i in v[2])) if r]
    for o in old:
        z = [r for r in new if r["target"].split("_")[0] == o["target"].split("_")[0] and X.names_in(r["expr"]) & X.names_in(o["expr"])]
        side = lambda e: -1 if "<" in e else 1  # noqa: E731
        if not z:
            silent += 1
        elif any(r["dir"] * side(r["expr"]) == o["dir"] * side(o["expr"]) for r in z):
            same += 1
        else:
            other += 1
print("against the pattern reader: same", same, "opposite", other, "not found by the new one", silent, "notes with ideas where the pattern reader had none", more)
led = (S.get("market-ai/claims/ledger.json", S.PRIVATE) or {}).get("claims", {})
import brain as B  # noqa: E402
rows = [[a["key"], a["n"], a["videos"], a["last"], (led.get("rule|" + B.fingerprint(a["rule"])) or {}).get("status") if a["rule"] else "x"] for a in ls]
held = [[c["words"], c.get("n"), c.get("p"), c["why"]] for f, c in led.items() if f.startswith("rule|") and c["status"] == "held"]
print(sealed_report.seal(json.dumps({"rows": rows[:400], "lack": s["lack"], "held": held, "names": Counter(c[0] for a in ls for c in a["causes"] for _ in range(a["n"])).most_common(), "effects": Counter(a["effect"][0] for a in ls for _ in range(a["n"])).most_common()}), CERT))
