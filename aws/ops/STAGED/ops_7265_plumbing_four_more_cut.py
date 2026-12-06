#!/usr/bin/env python3
"""ops 7265 - read only, re-runnable: the series for four more plumbing gauges, as the warehouse holds them.

Khalid, 2026-12-06: "also add united states repo rate, overnight spike signal stress and 4 week treasury secondary
market a huge spide signal stress , german 10 year minus italian 10 year, Claims on euro-area residents in foreign
currency". The repo board's overnight repo rate against the Fed's target, the four-week Treasury bill rate and the
federal funds rate, the two official ten-year yield files, and the Eurosystem's foreign-currency claims from the
dollar-shortage document. The cut travels in this report as a DATA block; nothing is written.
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
NAME = "ops_7265_plumbing_four_more_cut"
BUCKET = "justhodl-dashboard-live"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"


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
    cut = {"fred": {}, "board": {}, "yields": {}, "ecb": {}}
    with report(NAME) as r:
        def read(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        r.heading("ops 7265 - series for four more plumbing gauges (read only)")
        r.section("1. the overnight repo rate against the Fed's target (repo board)")
        for sid in ("D_REPO_TARGET", "D_SOFR_ADMIN", "GC_SURVEY", "SOFR"):
            try:
                h = read("data/repo-history/%s.json" % sid)
                d, v = h.get("dates") or [], h.get("values") or []
                cut["board"][sid] = {"label": h.get("label"), "dates": d, "values": v}
                r.log("%-14s %d points %s .. %s; last three %s | %s" % (sid, len(d), d[0] if d else None, d[-1] if d else None, list(zip(d[-3:], v[-3:])), clean(h.get("label"))[:110]))
            except Exception as e:  # noqa: BLE001
                r.log("%-14s not read: %s" % (sid, type(e).__name__))

        r.section("2. the four-week Treasury bill and the federal funds rate (warehouse resolver)")
        for sid in ("DTB4WK", "DFF", "EFFR", "DTB3", "DFEDTARU", "DFEDTARL", "DFEDTAR"):
            rows = series("fred:" + sid)
            cut["fred"][sid] = rows
            r.log("%-10s %s" % (sid, "%d observations %s .. %s (%s)" % (len(rows), rows[0][0], rows[-1][0], rows[-1][1]) if rows else "not served"))
            time.sleep(0.15)

        r.section("3. the two official ten-year yield files")
        for name in ("it-10y-tv.json", "de-10y-bbk.json"):
            try:
                doc = read("data/warm/official-yields/" + name)
                cut["yields"][name] = doc
                shape = {k: (type(v).__name__ + ("[%d]" % len(v) if isinstance(v, (list, dict)) else "=%s" % str(v)[:50])) for k, v in doc.items()} if isinstance(doc, dict) else type(doc).__name__
                r.log("%s: %s" % (name, clean(json.dumps(shape))[:600]))
                for key in ("dates", "closes", "values", "obs", "history"):
                    if isinstance(doc, dict) and isinstance(doc.get(key), list):
                        r.log("    %s: first %s, last three %s" % (key, str(doc[key][:1])[:60], str(doc[key][-3:])[:120]))
            except Exception as e:  # noqa: BLE001
                r.log("%s not read: %s" % (name, type(e).__name__))

        r.section("4. the Eurosystem's claims on euro-area residents in foreign currency")
        try:
            doc = read("data/ciss-dollar-shortage.json")
            s = (doc.get("series") or {}).get("AUX_FX_EA") or {}
            cut["ecb"]["AUX_FX_EA"] = s
            r.log("document generated %s; series keys %s" % (doc.get("generated_at"), sorted((doc.get("series") or {}).keys())))
            r.log("AUX_FX_EA: keys %s; %d points %s .. %s; last three %s" % (sorted(s.keys()), len(s.get("d") or []), (s.get("d") or [None])[0], (s.get("d") or [None])[-1], list(zip((s.get("d") or [])[-3:], (s.get("v") or [])[-3:]))))
            meta = [m for m in (doc.get("measures") or doc.get("definitions") or []) if isinstance(m, dict) and "AUX_FX_EA" in json.dumps(m)][:1]
            r.log("its description in the document: %s" % clean(json.dumps(meta))[:500])
        except Exception as e:  # noqa: BLE001
            r.log("not read: %s %s" % (type(e).__name__, clean(str(e))[:100]))
        body = gzip.compress(json.dumps(cut, separators=(",", ":")).encode(), 9)
        text = base64.b64encode(body).decode()
        r.lines.append("<!-- DATA four-more-cut.json.gz %d bytes" % len(body))
        r.lines.extend(text[i:i + 160] for i in range(0, len(text), 160))
        r.lines.append("DATA-END -->")


if __name__ == "__main__":
    main()
