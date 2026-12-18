"""ops 10620 - read-only: long-history macro inputs for the YoY turn study (Khalid, 2026-12-18: "I like the change over
year % change bcs it shows me trend Reversal. Is there any similar mathematical that you can add to my system that would
enhance it and help it predict future moves?").

Reads the same FRED series chart.html reads through the data proxy's /fred route (full history) and keeps only date and
value. The compact table is embedded in this report as one gzip+base64 block (DATA blocks), because a direct run commits
only the markdown report. Writes nothing public, changes nothing. Exits 1 only if no series could be read.
"""
import base64
import gzip
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_10620_yoy_turn_inputs"
PX = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36"}

FRED = ["CPIAUCSL", "CPILFESL", "PCEPILFE", "PPIACO", "PAYEMS", "INDPRO", "IPMAN", "TCU", "RSAFS", "RRSFS", "HOUST",
        "PERMIT", "M2SL", "M1SL", "BUSLOANS", "TOTALSL", "DGORDER", "NEWORDER", "AMTMNO", "CMRMTSPL", "W875RX1", "PI",
        "DSPIC96", "PCE", "CSUSHPINSA", "MANEMP", "AWHMAN", "CES0500000003", "UNRATE", "ICSA", "CCSA", "WALCL", "WM2NS",
        "GDPC1", "CP", "DCOILWTICO", "DGS10", "DGS2", "BAA10Y", "BAMLH0A0HYM2", "USREC", "UMCSENT", "TOTBKCR",
        "EXPGS", "IMPGS", "AHETPI", "JTSJOL", "TEMPHELPS", "CFNAI", "STLFSI4", "NFCI"]


def get(u, timeout=90):
    try:
        resp = urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=timeout)
        return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:2000]
    except Exception as e:  # noqa: BLE001
        return 0, str(e).encode()


def main():
    out = {}
    with report(NAME) as r:
        r.heading("YoY turn study inputs (FRED through the data proxy)")
        for s in FRED:
            st, body = 0, b""
            for attempt in range(3):
                st, body = get(PX + "/fred?series=%s&obs=20000" % s)
                if st == 200:
                    break
                time.sleep(2 + attempt * 3)
            n, first, last = 0, "", ""
            if st == 200:
                try:
                    bars = json.loads(body.decode("utf-8", "replace")).get("bars") or []
                    rows = [[b["date"], b["value"]] for b in bars if b.get("date") and isinstance(b.get("value"), (int, float))]
                    out[s] = rows
                    n = len(rows)
                    if rows:
                        first, last = rows[0][0], rows[-1][0]
                except Exception as e:  # noqa: BLE001
                    r.log("%s: parse error %s" % (s, e))
            r.log("%s: HTTP %s, %d rows %s..%s" % (s, st, n, first, last))
            time.sleep(0.3)
        blob = base64.b64encode(gzip.compress(json.dumps(out, separators=(",", ":")).encode())).decode()
        r.kv(series=len(out), asked=len(FRED), b64_bytes=len(blob))
        r.lines.append("<!-- DATA yoy-inputs %d" % len(blob))
        for i in range(0, len(blob), 3000):
            r.lines.append(blob[i:i + 3000])
        r.lines.append("DATA-END -->")
        if not out:
            r.fail("no series could be read")
            sys.exit(1)
        r.ok("%d of %d series read" % (len(out), len(FRED)))
    sys.exit(0)


if __name__ == "__main__":
    main()
