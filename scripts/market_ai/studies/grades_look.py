#!/usr/bin/env python3
"""grades_look - the short predictions checked so far, encrypted to the working session (this log is public): what each said, what happened, whether it leaned at all."""
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts/market_ai"), str(ROOT / "aws/ops/checks")]
import misses as MS  # noqa: E402
import sealed_report  # noqa: E402
import store as S  # noqa: E402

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
OUT = []


def say(*a):
    OUT.append(" ".join(str(x) for x in a))


d = S.get(S.PUB + "school.json")
q = d["short"]
say("made", q["made"], "for", q["for"], "graded", q["graded"], "today", q["graded_today"], "first", q["first"], "next", q["next_grade"], "misses", q["miss_count"])
say("report", json.dumps(q["report"])[:1500])
say("against first", json.dumps(q["against_first"])[:600])
for m in q["misses"][:30]:
    say("MISS", json.dumps({k: m[k] for k in ("id", "made", "until", "odds", "base", "yes", "z", "verdict", "why", "change", "moved", "misled")})[:700])
for c in sorted(q["calls"], key=lambda c: c["h"]):
    say("CALL", c["id"], c["until"], c["odds"], c["base"], c["standing"], "lean" if abs(c["odds"] - c["base"]) >= MS.LEAN else "")
done = S.get(S.PRIV + "school/grades.json", S.PRIVATE) or {}
rows = done.get("rows") if "rows" in done else done
for k, r in sorted((rows or {}).items())[:200]:
    say("GRADE", k, {a: r.get(a) for a in ("p", "base", "y", "x", "z", "to", "st", "tr")}, MS.right(r))
kept = S.get_npz("market-ai/kept/inputs.npz") or {}
for k in ("SPY", "QQQ", "IWM", "EEM", "TLT", "HYG", "GOLD", "OIL", "DXY", "BTC", "IEF"):
    say("PRICE", k, [(int(d), float(c)) for d, c in zip(kept["d|" + k][-5:], kept["c|" + k][-5:])] if "d|" + k in kept else None)
br = (d.get("claims") or {}).get("brain") or {}
say("BRAIN", json.dumps({k: v for k, v in br.items() if not isinstance(v, list)})[:4000])
say("BRAIN LISTS", {k: len(v) for k, v in br.items() if isinstance(v, list)})
print(len(rows or {}), "grades")
print(sealed_report.seal("\n".join(OUT), CERT))
