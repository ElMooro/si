#!/usr/bin/env python3
"""ops 7263 - read only, re-runnable: the series for three more plumbing gauges, as the warehouse holds them.

Khalid, 2026-12-06: "i think you should add DXY, and ice bank of america semi worst from fred , also btp bund".
The six H.10 exchange rates the dollar index is rebuilt from, the ICE BofA semi-annual yield-to-worst series, and
whatever the warehouse holds for Italian and German ten-year yields (the repo board's rows, the sovereign desk's
document, FRED's monthly long-term rates). The cut travels in this report as a DATA block; nothing is written.
"""
from pathlib import Path
import base64
import gzip
import json
import re
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7263_plumbing_more_series_cut"
BUCKET = "justhodl-dashboard-live"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
FRED = ("DEXUSEU DEXJPUS DEXUSUK DEXCAUS DEXSDUS DEXSZUS DTWEXBGS BAMLC0A0CMSYTW BAMLC0A4CBBBSYTW BAMLH0A0HYM2SYTW BAMLH0A3HYCSYTW BAMLHE00EHYISYTW BAMLEMCBPISYTW "
        "BAMLH0A0HYM2 BAMLC0A0CM IRLTLT01ITM156N IRLTLT01DEM156N").split()
WORDS = re.compile(r"btp|bund|ital|german|IT10|DE10|periph|spread.*(it|de)\b", re.I)


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    return re.sub(r"\b[A-Za-z0-9_\-]{48,}\b", "<long token>", text).replace("\n", " ")


def series(sid):
    for attempt in range(2):
        try:
            with urllib.request.urlopen(urllib.request.Request(PROXY + "/series?id=" + urllib.parse.quote(sid), headers={"User-Agent": "Mozilla/5.0 jh-ops"}), timeout=90) as resp:
                doc = json.loads(resp.read())
            rows = []
            for row in doc.get("obs") or doc.get("bars") or []:
                d, v = (row[0], row[1]) if isinstance(row, list) else (row.get("time") or row.get("date"), row.get("close", row.get("value")))
                try:
                    v = float(v)
                except (TypeError, ValueError):
                    continue
                if d and v == v:
                    rows.append([str(d)[:10], v])
            return sorted(rows)
        except Exception:  # noqa: BLE001
            time.sleep(2)
    return []


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    cut = {"fred": {}, "board": {}, "other": {}}
    with report(NAME) as r:
        def read(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        r.heading("ops 7263 - series for the dollar, credit yields and BTP-Bund, as the warehouse holds them (read only)")
        r.section("1. FRED series through the resolver")
        for sid in FRED:
            rows = series("fred:" + sid)
            cut["fred"][sid] = rows
            r.log("%-18s %s" % (sid, "%d observations %s .. %s (%s)" % (len(rows), rows[0][0], rows[-1][0], rows[-1][1]) if rows else "not served"))
            time.sleep(0.15)

        r.section("2. the repo board's rows on Italian and German yields")
        try:
            board = read("data/repo.json")
            rows = []

            def walk(node, depth=0):
                if isinstance(node, dict):
                    ident = node.get("id") or node.get("sid")
                    label = node.get("label") or node.get("name") or node.get("title")
                    if ident and label and (WORDS.search(str(label)) or WORDS.search(str(ident))):
                        rows.append(node)
                    if depth < 6:
                        for v in node.values():
                            walk(v, depth + 1)
                elif isinstance(node, list) and depth < 6:
                    for v in node[:4000]:
                        walk(v, depth + 1)
            walk(board)
            r.log("board top-level keys: %s; matching rows: %d" % (sorted(board.keys())[:14], len(rows)))
            seen = set()
            for row in rows:
                ident = str(row.get("id") or row.get("sid"))
                if ident in seen:
                    continue
                seen.add(ident)
                small = {k: v for k, v in row.items() if not isinstance(v, (dict, list))}
                r.log("    %s" % clean(json.dumps(small))[:330])
                if len(seen) <= 40:
                    try:
                        hist = read("data/repo-history/%s.json" % ident)
                        pts = hist.get("history") or hist.get("obs") or hist.get("points") or hist.get("data") or []
                        r.log("        history: keys %s; %d points; first %s last %s" % (sorted(hist.keys())[:8], len(pts), str(pts[:1])[:60], str(pts[-1:])[:60]))
                        cut["board"][ident] = {"row": small, "history": pts}
                    except Exception as e:  # noqa: BLE001
                        r.log("        history not read: %s" % type(e).__name__)
        except Exception as e:  # noqa: BLE001
            r.log("the board was not read: %s %s" % (type(e).__name__, clean(str(e))[:100]))

        r.section("3. the sovereign desk and the bond war room")
        for key in ("data/ciss-sovereign.json", "data/bond-warroom.json", "data/sovereign-gssi.json"):
            try:
                doc = read(key)
                text = json.dumps(doc)
                names = sorted(set(m.group(0) for m in re.finditer(r'"[^"]{0,60}(?:[Bb][Tt][Pp]|[Bb]und|IT_DE|it_de|ITDE|italy)[^"]{0,40}"', text)))[:30]
                r.log("%s: %s bytes; top keys %s" % (key, format(len(text), ","), sorted(doc.keys())[:16]))
                r.log("    names touching BTP / Bund / Italy: %s" % clean(names)[:900])
            except Exception as e:  # noqa: BLE001
                r.log("%s not read: %s" % (key, type(e).__name__))
        for sid in ("ecb:IRS.M.IT.L.L40.CI.0000.EUR.N.Z", "ecb:IRS.M.DE.L.L40.CI.0000.EUR.N.Z", "TVC:IT10Y", "TVC:DE10Y", "tv:TVC:IT10Y", "tv:TVC:DE10Y", "TVC:IT10", "TVC:DE10"):
            rows = series(sid)
            cut["other"][sid] = rows
            r.log("%-40s %s" % (sid, "%d observations %s .. %s (%s)" % (len(rows), rows[0][0], rows[-1][0], rows[-1][1]) if rows else "not served"))
        body = gzip.compress(json.dumps(cut, separators=(",", ":")).encode(), 9)
        text = base64.b64encode(body).decode()
        r.lines.append("<!-- DATA more-series-cut.json.gz %d bytes" % len(body))
        r.lines.extend(text[i:i + 160] for i in range(0, len(text), 160))
        r.lines.append("DATA-END -->")


if __name__ == "__main__":
    main()
