#!/usr/bin/env python3
"""ops 7052 - READ-ONLY audit before a world map is added to nine desks (Khalid, 2026-11-29: "add it to all these").

For every document those desks read it prints: size, when it was written, its outline, and every place in it that holds
one row per country (which countries, which fields).  It lists what the World Bank, IMF, TIC and PortWatch banks hold.
Documents small enough are embedded (FIXTURE) so the pages can be built and tested against real figures.

Nothing is deployed, invoked or written.  Re-runnable.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import csv
import gzip
import io
import json
import re
import sys
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7052_world_map_candidates_audit"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
PRIVATE_FIELD = re.compile(r'"(isin|cusip|figi|sedol|underlier_id)[^"]*"\s*:', re.I)

# desk -> the documents its page reads (from the page scripts) and the banks behind it
DOCS = [
    ("1 cycle", "data/global-business-cycle.json", True),
    ("1 cycle", "data/global-business-cycle-composite-history.json", False),
    ("1 cycle", "data/global-business-cycle-history.json", False),
    ("1 recession", "data/global-recession.json", True),
    ("1 recession", "data/oecd-cli.json", True),
    ("2 money flow", "data/global-flow-map.json", True),
    ("2 money flow", "data/global-flow-map-history.json", False),
    ("2 money flow", "data/global-flow-desk.json", False),
    ("3 capital inflows", "data/capital-inflows.json", True),
    ("3 capital inflows", "data/tic-flows.json", True),
    ("4 trade", "data/port-cargo.json", True),
    ("4 trade", "data/portwatch.json", True),
    ("4 trade", "data/trade-nowcast.json", True),
    ("4 trade", "data/import-canary.json", True),
    ("5 world data", "data/warm/worldbank-full/manifest.json", False),
    ("5 world data", "data/warm/imf-full/manifest.json", False),
    ("5 world data", "data/provider-catalog.json", False),
    ("6 geo risk", "data/geopolitical-risk.json", True),
    ("7 cross-border", "data/bis-crossborder.json", True),
    ("7 cross-border", "data/eurodollar-plumbing.json", False),
    ("7 cross-border", "data/eurodollar-stress.json", False),
    ("8 global macro", "data/global-macro.json", True),
    ("9 positioning", "data/cot-desk.json", False),
]
PREFIXES = ["data/warm/worldbank-full/", "data/warm/imf-full/", "data/warm/tic-full/", "data/warm/tic/", "data/warm/portwatch/", "data/warm/oecd/cycle/", "data/warm/bis/",
            "data/warm/worldbank-wgi/", "data/warm/wui/", "data/warm/gpr/", "data/tic-view/", "data/cot-desk/", "data/warm/cftc/history/"]
WB_PROBES = ["NY.GDP.MKTP.KD.ZG", "FP.CPI.TOTL.ZG", "GC.DOD.TOTL.GD.ZS", "BN.CAB.XOKA.GD.ZS", "FI.RES.TOTL.CD", "SL.UEM.TOTL.ZS", "NY.GDP.PCAP.CD", "NY.GDP.MKTP.CD", "SP.POP.TOTL",
             "NE.TRD.GNFS.ZS", "DT.DOD.DECT.GN.ZS", "FR.INR.RINR", "PA.NUS.FCRF", "BX.KLT.DINV.WD.GD.ZS", "NY.GNS.ICTR.ZS"]
ISO3 = re.compile(r"^[A-Z]{3}$")
ISO2 = re.compile(r"^[A-Z]{2}$")
COUNTRY_FIELDS = {"iso3", "iso", "iso2", "country", "country_code", "code", "country_name", "economy", "area", "ref_area", "geo", "nation"}


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def short(v, n=70):
    s = json.dumps(v, ensure_ascii=False, default=str) if not isinstance(v, str) else repr(v)
    return s if len(s) <= n else s[:n] + "..."


def outline(v, depth=0, limit=4, out=None, path=""):
    out = [] if out is None else out
    pad = "  " * depth
    if isinstance(v, dict):
        keys = list(v.keys())
        many = len(keys) > 45
        show = keys[:6] if many else keys
        if many:
            out.append("%s{%d keys, e.g. %s}" % (pad, len(keys), ", ".join(map(str, keys[:8]))))
        for k in show[:45]:
            x = v[k]
            if isinstance(x, (dict, list)) and depth < limit:
                out.append("%s%s: %s" % (pad, k, "{%d}" % len(x) if isinstance(x, dict) else "[%d]" % len(x)))
                outline(x, depth + 1, limit, out, path + "/" + str(k))
            else:
                out.append("%s%s: %s" % (pad, k, short(x)))
            if many:
                break                                    # one sample value of a homogeneous map is enough
    elif isinstance(v, list):
        if v:
            x = v[0]
            if isinstance(x, (dict, list)) and depth < limit:
                out.append("%s[0] of %d:" % (pad, len(v)))
                outline(x, depth + 1, limit, out, path + "[]")
            else:
                out.append("%s[%d] %s" % (pad, len(v), short(v[:6], 110)))
    else:
        out.append("%s%s" % (pad, short(v)))
    return out


def containers(v, path="", found=None, depth=0):
    """Every place holding one row per country: a map keyed by ISO codes, or a list whose rows name a country."""
    found = [] if found is None else found
    if depth > 6:
        return found
    if isinstance(v, dict):
        keys = [k for k in v.keys() if isinstance(k, str)]
        iso3 = [k for k in keys if ISO3.match(k)]
        iso2 = [k for k in keys if ISO2.match(k)]
        if len(iso3) >= 5 and len(iso3) >= 0.6 * len(keys):
            row = v[iso3[0]]
            found.append((path or "/", "map by ISO3", len(iso3), sorted(iso3), sorted(row.keys()) if isinstance(row, dict) else type(row).__name__, row))
        elif len(iso2) >= 5 and len(iso2) >= 0.6 * len(keys):
            row = v[iso2[0]]
            found.append((path or "/", "map by two letters", len(iso2), sorted(iso2), sorted(row.keys()) if isinstance(row, dict) else type(row).__name__, row))
        else:
            for k in keys[:400]:
                containers(v[k], path + "/" + k, found, depth + 1)
    elif isinstance(v, list) and v and isinstance(v[0], dict):
        fields = set(str(k).lower() for k in v[0].keys())
        hit = sorted(fields & COUNTRY_FIELDS)
        if hit and len(v) >= 4:
            names = []
            for row in v:
                for f in ("iso3", "iso", "iso2", "country_code", "code", "country", "country_name", "economy", "area", "name"):
                    x = row.get(f) if isinstance(row, dict) else None
                    if isinstance(x, str) and x:
                        names.append(x)
                        break
            found.append((path + "[]", "list, rows name a country by %s" % hit, len(v), names, sorted(v[0].keys()), v[0]))
        else:
            for i, x in enumerate(v[:3]):
                containers(x, path + "[%d]" % i, found, depth + 1)
    return found


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    now = datetime.now(timezone.utc)
    emitted = 0
    with report(NAME) as r:
        def say(text, limit=2400):
            r.log(clean(text)[:limit])

        r.heading("7052 - what the nine desks' documents hold, country by country, %s (read-only)" % now.isoformat(timespec="minutes"))
        keep = []
        for desk, key, want in DOCS:
            r.section("%s - %s" % (desk, key))
            try:
                obj = s3.get_object(Bucket=LIVE, Key=key)
            except Exception as exc:                     # noqa: BLE001
                say("NOT THERE: %s" % type(exc).__name__)
                continue
            body = obj["Body"].read()
            raw = gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body
            say("%d bytes (%d as text), written %s" % (len(body), len(raw), obj["LastModified"].strftime("%Y-%m-%d %H:%M UTC")))
            try:
                doc = json.loads(raw)
            except Exception as exc:                     # noqa: BLE001
                say("not JSON: %s" % str(exc)[:120])
                continue
            for line in outline(doc)[:210]:
                say("  " + line, 400)
            found = containers(doc)
            for path, kind, n, names, fields, row in found[:14]:
                say("COUNTRIES at %s (%s): %d -> %s" % (path, kind, n, " ".join(map(str, names[:230]))), 1700)
                say("    fields of a row: %s" % fields, 900)
                say("    one row: %s" % short(row, 900), 1100)
            if not found:
                say("no per-country rows found in it")
            text = raw.decode("utf-8", "replace")
            private = len(PRIVATE_FIELD.findall(text))
            address = text.count("\x40")
            if private or address:
                say("it carries %d identifier fields and %d address marks: not embedded" % (private, address))
            elif want:
                packed = gzip.compress(json.dumps(doc, separators=(",", ":"), sort_keys=True).encode(), 9)
                if len(packed) <= 330000 and emitted + len(packed) <= 1900000:
                    keep.append((key.split("/")[-1].replace(".json", ""), packed))
                    emitted += len(packed)
                else:
                    say("too large to embed (%d bytes packed)" % len(packed))

        r.section("The banks: what is kept under each folder")
        for prefix in PREFIXES:
            try:
                first = s3.list_objects_v2(Bucket=LIVE, Prefix=prefix, Delimiter="/", MaxKeys=60)
            except Exception as exc:                     # noqa: BLE001
                say("%s: %s" % (prefix, type(exc).__name__))
                continue
            folders = [p["Prefix"][len(prefix):] for p in first.get("CommonPrefixes") or []]
            files = [(o["Key"][len(prefix):], o["Size"], o["LastModified"].strftime("%Y-%m-%d")) for o in first.get("Contents") or []]
            if not folders and not files:
                say("%s: nothing" % prefix)
                continue
            say("%s: folders %s%s | files %s" % (prefix, folders[:40], " (more)" if first.get("IsTruncated") else "", files[:14]), 1800)
            for f in folders[:6]:
                sub = s3.list_objects_v2(Bucket=LIVE, Prefix=prefix + f, MaxKeys=8)
                say("    %s%s -> %s" % (prefix, f, [(o["Key"][len(prefix) + len(f):], o["Size"], o["LastModified"].strftime("%Y-%m-%d")) for o in sub.get("Contents") or []]), 1200)

        r.section("The World Bank bank: fifteen well-known indicators")
        wb = "data/warm/worldbank-full/"
        hits = {}
        for code in WB_PROBES:
            for guess in ("src/%s.zip" % code, "src/%s.csv.gz" % code, "%s.zip" % code, "indicators/%s.json.gz" % code, "src/%s.json.gz" % code):
                try:
                    head = s3.head_object(Bucket=LIVE, Key=wb + guess)
                    hits[code] = (guess, head["ContentLength"], head["LastModified"].strftime("%Y-%m-%d"))
                    break
                except Exception:                        # noqa: BLE001
                    continue
        say("found by name: %s" % hits, 2000)
        if not hits:
            page = s3.list_objects_v2(Bucket=LIVE, Prefix=wb + "src/", MaxKeys=12)
            say("first keys under src/: %s" % [o["Key"] for o in page.get("Contents") or []], 1500)
        for code, (guess, _, _) in list(hits.items())[:3]:
            body = s3.get_object(Bucket=LIVE, Key=wb + guess)["Body"].read()
            try:
                if guess.endswith(".zip"):
                    zf = zipfile.ZipFile(io.BytesIO(body))
                    say("%s: files in it %s" % (code, [(n, zf.getinfo(n).file_size) for n in zf.namelist()]), 900)
                    for n in zf.namelist():
                        text = zf.read(n).decode("utf-8-sig", "replace")
                        lines = text.splitlines()
                        say("    %s: %d lines; first five:" % (n, len(lines)), 300)
                        for line in lines[:5]:
                            say("      " + line[:420], 460)
                        if n.lower().endswith(".csv") and "Metadata" not in n:
                            rows = [row for row in csv.reader(io.StringIO(text)) if len(row) > 8]
                            if rows:
                                head_i = next((i for i, row in enumerate(rows) if row and row[0].strip() == "Country Name"), 0)
                                header, data = rows[head_i], rows[head_i + 1:]
                                years = [h for h in header if h.strip().isdigit()]
                                last = {}
                                for row in data:
                                    for h, x in zip(header, row):
                                        if h.strip().isdigit() and x.strip():
                                            last[row[1]] = h.strip()
                                by_year = {}
                                for y in last.values():
                                    by_year[y] = by_year.get(y, 0) + 1
                                say("    %d economies, years %s to %s; newest year with a figure, by count: %s" % (len(data), years[0] if years else "?", years[-1] if years else "?", dict(sorted(by_year.items())[-6:])), 700)
                else:
                    text = gzip.decompress(body).decode("utf-8", "replace")
                    say("%s: %d characters; starts %s" % (code, len(text), text[:600]), 800)
            except Exception as exc:                     # noqa: BLE001
                say("%s could not be opened: %s" % (code, str(exc)[:160]))

        for name, packed in keep:
            b64 = base64.b64encode(packed).decode()
            r.lines.append("<!-- FIXTURE %s %d bytes" % (name, len(packed)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("FIXTURE-END -->")
        r.kv(documents=len(DOCS), embedded=len(keep), embedded_bytes=emitted)
        r.ok("READ-ONLY: nothing was deployed, invoked or written")


if __name__ == "__main__":
    main()
