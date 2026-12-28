"""yield_rows - government bond yields of the watchlist no quote service sells, and the gap between two of them, from the banks other
engines fill each day: Taiwan and Iceland from their central banks (justhodl-world-curves), the US Treasury's own par curve, and the daily
closes the bond war room keeps for the other countries, on top of the official curve where a central bank or ministry publishes one.
A gap is always two readings of the same day.  A row is always the yield itself: his lists also write "1 minus" some of them, and the vault
keeps both spellings under one plain name, which other engines read as the yield."""
import gzip
import json
import re
from datetime import date

LIB, PAR, OFF = "data/warm/world-curves/series.json.gz", "data/warm/treasury-par/curve.json.gz", "data/warm/official-yields/%s.json"
OWN = ("TW", "IS")
HOME = {"DE": ("bbk", "Bundesbank"), "JP": ("mof", "Japan's Ministry of Finance"), "CA": ("boc", "Bank of Canada"), "AU": ("rba", "Reserve Bank of Australia")}
ECB = "world-curves-bank/v1/ecb.json.gz"
ONE = r"([A-Z]{2})(\d\d)(M?)Y"
SHAPE = re.compile("^%s(?:-TVC:%s)?$" % (ONE, ONE))
FRESH = 12                                  # days a reading may be old and still count as today's


def legs(symbol, exchanges):
    """[(country, maturity, "M" for months)] of a row this module may answer, or None"""
    m = SHAPE.match(symbol or "")
    g = m and m.groups()
    if not m or not set(exchanges or ()) & ({"TVC"} if g[3] else {"TVC", "1-TVC"}):
        return None
    return [g[:3]] + ([g[3:]] if g[3] else [])


class Yields:
    def __init__(self, s3, bucket):
        self.s3, self.bucket, self.kept, self.lib = s3, bucket, {}, None

    def load(self, key):
        try:
            b = self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()
            return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
        except Exception:  # noqa: BLE001 - a bank that does not answer leaves the row as it is
            return {}

    def rows(self, leg):
        """({day: percent}, source in words)"""
        if leg in self.kept:
            return self.kept[leg]
        cc, n, months = leg[0], int(leg[1]), leg[2]
        out, words = {}, ""
        if cc in OWN and not months:
            if self.lib is None:
                self.lib = {x["id"]: x["obs"] for x in self.load(LIB).get("series") or [] if x["id"][:2] in OWN and x["id"][2:3].isdigit()}
            out, words = dict(self.lib.get("%s%02dY" % (cc, n)) or []), "central bank of %s" % {"TW": "Taiwan", "IS": "Iceland"}[cc]
        elif cc == "US":
            out, words = {d: v.get("%d%s" % (n, months or "Y")) for d, v in (self.load(PAR).get("rows") or {}).items()}, "US Treasury par curve"
        if not out:
            doc = self.load(OFF % ("%s-%d%s-tv" % (cc.lower(), n, "m" if months else "y")))
            out, words = {o.get("date"): o.get("value") for o in doc.get("observations") or []}, "daily close"
            if cc in HOME and not months:
                own = self.load(OFF % ("%s-%dy-%s" % (cc.lower(), n, HOME[cc][0]))).get("observations") or []
                if own:
                    out, words = {**out, **{o.get("date"): o.get("value") for o in own}}, HOME[cc][1]
            elif cc == "EU" and n in (2, 10) and not months and not out:
                out, words = {r[0]: r[1] for r in (self.load(ECB).get("v") or {}).get("YC.AAA.%d" % n) or []}, "European Central Bank, AAA governments"
        self.kept[leg] = ({d: float(v) for d, v in out.items() if d and isinstance(v, (int, float))}, words)
        return self.kept[leg]

    def pick(self, symbol, exchanges, today):
        """The fields of the row, or None."""
        q = legs(symbol, exchanges)
        if not q:
            return None
        got = [self.rows(x) for x in q]
        days = sorted(set.intersection(*[set(r) for r, _w in got]))[-2:]
        if not days or (today - date.fromisoformat(days[-1][:10])).days > FRESH:
            return None
        val = [round(got[0][0][d] - (got[1][0][d] if len(got) > 1 else 0), 4) for d in days]
        words = " minus ".join("%s %s-%s" % (c, int(n), "month" if m else "year") for c, n, m in q)
        return {"value": val[-1], "prev": val[-2] if len(val) > 1 else None, "chg_pct": None, "unit": "percentage points" if len(q) > 1 else "%", "asof": days[-1], "observation_date": days[-1], "status": "LIVE",
                "frequency": "D", "source": "yields:" + "+".join(dict.fromkeys(w for _r, w in got)), "resolved_via": "yields:" + symbol,
                "definition": words + " government yield" + (", both of the same day" if len(q) > 1 else ""), "resolution_note": "from the banks other engines fill each day"}
