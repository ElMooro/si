#!/usr/bin/env python3
"""ops 7039 - READ-ONLY: can a second bank supply the currencies the FMP price bank lacks?

The FMP price bank has no pair for 18 of the map's countries (Angola, Azerbaijan, Belarus, Bhutan, Eritrea, the
Falklands, Iran, Kyrgyzstan, North Korea, Mongolia, Mauritania, the Solomons, South Sudan, Suriname, Syria, Venezuela,
Vanuatu, Zimbabwe). This looks at the Polygon grouped currency files, the FMP currency list and the BIS folder.
Nothing is written.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7039_dollar_map_second_bank"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
MISSING = "AOA AZN BYN BTN ERN FKP IRR KGS KPW MNT MRU SBD SSP SRD SYP VES VED VUV ZWG ZWL SLE XCD ANG TOP WST STN GIP".split()
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def say(text):
            r.log(clean(text)[:1900])

        def listing(prefix, delimiter=None, limit=100000):
            out, folders = [], []
            kw = {"Bucket": LIVE, "Prefix": prefix}
            if delimiter:
                kw["Delimiter"] = delimiter
            for page in s3.get_paginator("list_objects_v2").paginate(**kw):
                out += [(o["Key"], o["Size"], o["LastModified"]) for o in page.get("Contents") or []]
                folders += [p["Prefix"] for p in page.get("CommonPrefixes") or []]
                if len(out) >= limit:
                    break
            return out, folders

        def doc(key):
            body = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            if key.endswith(".gz") or body[:2] == b"\x1f\x8b":
                body = gzip.decompress(body)
            return json.loads(body)

        r.heading("7039 - a second bank for the currencies the first one lacks, %s" % now.isoformat(timespec="minutes"))

        r.section("1. Polygon grouped currency files")
        for folder in ("data/warm/polygon-bank/grouped-fx/", "data/warm/polygon-bank/tickers-fx/"):
            got, sub = listing(folder)
            got.sort()
            say("%s: %d objects, %.1f MB; folders %s; first %s; last %s" % (folder, len(got), sum(s for _, s, _ in got) / 1e6, [x[len(folder):] for x in sub][:8],
                                                                         [(k[len(folder):], s) for k, s, _ in got[:2]], [(k[len(folder):], s, m.strftime("%m-%d %H:%M")) for k, s, m in got[-3:]]))
            if not got:
                continue
            key = got[-1][0]
            try:
                d = doc(key)
                say("  newest file %s: %s" % (key[len(folder):], (list(d.keys())[:14] if isinstance(d, dict) else "a list of %d" % len(d))))
                rows = d if isinstance(d, list) else d.get("results") or d.get("rows") or d.get("tickers") or d.get("data") or []
                say("  rows: %d; a row: %s" % (len(rows), json.dumps(rows[0])[:300] if rows else None))
                if isinstance(d, dict) and d.get("fields"):
                    say("  fields: %s" % d["fields"])
                names = []
                for x in rows:
                    t = x.get("T") or x.get("ticker") or x.get("symbol") if isinstance(x, dict) else (x[0] if isinstance(x, (list, tuple)) and x else None)
                    if isinstance(t, str):
                        names.append(t)
                usd = sorted(n for n in names if "USD" in n)
                say("  %d names, %d with USD; a sample: %s" % (len(names), len(usd), usd[:12]))
                for c in MISSING:
                    hits = [n for n in names if re.search(r"USD%s$|%sUSD$" % (c, c), n)]
                    rows_hit = [x for x in rows if (x.get("T") or x.get("ticker") or x.get("symbol") if isinstance(x, dict) else (x[0] if x else None)) in hits][:2]
                    say("    %s: %s %s" % (c, hits, [json.dumps(x)[:160] for x in rows_hit]))
            except Exception as exc:
                say("  newest file unreadable: %s: %s" % (type(exc).__name__, str(exc)[:160]))
            if folder.endswith("grouped-fx/"):
                days = sorted(set(m.group(0) for k, _, _ in got for m in [re.search(r"\d{4}-\d{2}-\d{2}", k)] if m))
                say("  days held: %d, %s to %s; days of the last 400: %d" % (len(days), days[0] if days else None, days[-1] if days else None, len([x for x in days if x >= "2025-10-25"])))

        r.section("2. The FMP currency list and the price bank")
        got, _ = listing("data/warm/fmp/forex-list/")
        got.sort()
        say("forex-list: %d objects, last %s" % (len(got), [(k.rsplit("/", 1)[-1], s) for k, s, _ in got[-2:]]))
        if got:
            try:
                d = doc(got[-1][0])
                rows = d if isinstance(d, list) else d.get("rows") or d.get("data") or []
                say("  rows %d; a row: %s" % (len(rows), json.dumps(rows[0])[:240] if rows else None))
                syms = [x.get("symbol") for x in rows if isinstance(x, dict) and isinstance(x.get("symbol"), str)]
                for c in MISSING:
                    say("    %s in the list: %s" % (c, [s for s in syms if s in ("USD" + c, c + "USD")]))
                eur = sorted(s for s in syms if s.startswith("EUR") and s[3:] in MISSING)
                say("  listed against the euro: %s" % eur)
            except Exception as exc:
                say("  unreadable: %s" % exc)
        px, _ = listing("data/warm/fmp/historical-price-eod-full/")
        have = {k.rsplit("/", 1)[-1].replace(".json.gz", "") for k, _, _ in px}
        for c in MISSING:
            say("    price bank series naming %s: %s" % (c, sorted(n for n in have if re.fullmatch(r"[A-Z]{6}", n) and c in (n[:3], n[3:]))[:10]))

        r.section("3. The BIS folder")
        _, sub = listing("data/warm/bis/", delimiter="/")
        say("data/warm/bis/ folders: %s" % [x[len("data/warm/bis/"):] for x in sub][:60])
        got, _ = listing("data/warm/bis/", limit=3000)
        xr = [(k, s) for k, s, _ in got if re.search(r"xru|xr_|exchange|WS_XRU|eer", k, re.I)]
        say("objects named for exchange rates (first 20 of %d): %s" % (len(xr), [(k[len("data/warm/bis/"):], s) for k, s in xr[:20]]))
        r.section("4. The BIS dollar exchange rates file")
        for key in ("data/warm/bis/data/WS_XRU.dat.gz",):
            try:
                head = s3.head_object(Bucket=LIVE, Key=key)
                body = gzip.decompress(s3.get_object(Bucket=LIVE, Key=key)["Body"].read())
                say("%s: written %s, %d bytes unpacked; it begins: %r" % (key, head["LastModified"].strftime("%Y-%m-%d %H:%M"), len(body), body[:700].decode("utf-8", "replace")))
                text = body.decode("utf-8", "replace")
                lines = text.split("\n")
                say("lines: %d; line 2: %r; line 3: %r" % (len(lines), lines[1][:400] if len(lines) > 1 else None, lines[2][:400] if len(lines) > 2 else None))
                for c in ("AZN", "BYN", "KGS", "MNT", "IRR", "AOA", "SRD", "SYP", "VES", "MRU", "SSP", "ERN", "KPW", "BTN", "SBD", "VUV", "ZWG", "FKP", "EUR", "JPY"):
                    hits = [ln for ln in lines if c in ln[:200]]
                    say("  %s: %d lines; first %r; last %r" % (c, len(hits), hits[0][:260] if hits else None, hits[-1][-200:] if hits else None))
            except Exception as exc:
                say("%s: %s: %s" % (key, type(exc).__name__, str(exc)[:200]))
        got, _ = listing("data/warm/bis/", limit=3000)
        say("every object under data/warm/bis/ (%d): %s" % (len(got), [(k[len("data/warm/bis/"):], s, m.strftime("%m-%d")) for k, s, m in got[:40]]))
        r.ok("read only: nothing was written, invoked or changed")


if __name__ == "__main__":
    main()
