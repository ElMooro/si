#!/usr/bin/env python3
"""ops 7060 - what a "pick any indicator and see the world" map can draw from the World Bank and IMF banks (READ-ONLY).

Khalid, 2026-11-29: "World Bank and IMF data (data.html) - pick any indicator (inflation, debt to GDP, reserves, current
account) and see the world".  The banks hold zip and xml files, which the site does not hand out; a map needs one small
document per indicator.  Before an engine is written this op reads the banks as they are:
  1. the World Bank bank's own state and catalogue: how many indicators, how large, how fresh;
  2. inside a handful of its files: the files of a zip, the columns, the economies, the years, the notes;
  3. the IMF bank: the World Economic Outlook file's structure, its indicators, areas and years, and what else is banked;
  4. the governance bank (WGI);
  5. a cut of real figures (FIXTURE) so the page is built and tested against them.
Nothing is deployed, invoked or written.  Re-runnable.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import csv
import gzip
import io
import json
import random
import re
import sys
import time
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7060_world_data_audit"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
WB, IMF, WGI = "data/warm/worldbank-full/", "data/warm/imf-full/", "data/warm/worldbank-wgi/"
PICK = ("FP.CPI.TOTL.ZG", "GC.DOD.TOTL.GD.ZS", "FI.RES.TOTL.CD", "BN.CAB.XOKA.GD.ZS", "NY.GDP.MKTP.KD.ZG", "NY.GDP.PCAP.CD", "SP.POP.TOTL", "SL.UEM.TOTL.ZS", "NY.GDP.MKTP.CD", "NE.EXP.GNFS.ZS")
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def outline(v, depth=0, many=40):
    if isinstance(v, dict):
        if depth >= 3:
            return "{%d keys}" % len(v)
        keys = list(v)
        return "{" + ", ".join("%s: %s" % (k, outline(v[k], depth + 1)) for k in keys[:many]) + (", ... +%d" % (len(keys) - many) if len(keys) > many else "") + "}"
    if isinstance(v, list):
        return "[%d x %s]" % (len(v), outline(v[0], depth + 1) if v else "")
    s = repr(v)
    return s if len(s) <= 60 else s[:57] + "..."


def table_of(raw):
    """The data table of one World Bank indicator zip: (files, header, rows, country metadata, indicator metadata)."""
    zf = zipfile.ZipFile(io.BytesIO(raw))
    names = zf.namelist()
    data = next((n for n in names if n.startswith("API_")), None)
    out = {"files": names, "head": None, "rows": [], "countries": {}, "meta": {}, "preamble": []}
    if data:
        text = zf.read(data).decode("utf-8-sig", "replace")
        lines = list(csv.reader(io.StringIO(text)))
        at = next((i for i, row in enumerate(lines) if row and row[0] == "Country Name"), None)
        out["preamble"] = [row for row in lines[:at or 0] if row]
        if at is not None:
            out["head"] = lines[at]
            out["rows"] = [row for row in lines[at + 1:] if len(row) > 4]
    for n in names:
        if n.startswith("Metadata_Country"):
            for row in csv.DictReader(io.StringIO(zf.read(n).decode("utf-8-sig", "replace"))):
                out["countries"][row.get("Country Code")] = {"region": row.get("Region"), "income": row.get("IncomeGroup"), "name": row.get("TableName")}
        if n.startswith("Metadata_Indicator"):
            rows = list(csv.DictReader(io.StringIO(zf.read(n).decode("utf-8-sig", "replace"))))
            if rows:
                out["meta"] = {k: (v or "")[:400] for k, v in rows[0].items() if k}
    return out


def doc_of(code, t):
    """The small document a map would read for one indicator."""
    head = t["head"]
    years = [h for h in head[4:] if h.strip().isdigit()]
    first = 4
    rows, agg = {}, {}
    for row in t["rows"]:
        vals = []
        for i, y in enumerate(years):
            cell = row[first + i].strip() if first + i < len(row) else ""
            try:
                vals.append(float(cell) if cell else None)
            except ValueError:
                vals.append(None)
        if not any(v is not None for v in vals):
            continue
        c = t["countries"].get(row[1]) or {}
        (rows if c.get("region") else agg)[row[1]] = vals
    lo = next((i for i in range(len(years)) if any(v[i] is not None for v in rows.values())), 0)
    hi = next((i for i in range(len(years) - 1, -1, -1) if any(v[i] is not None for v in rows.values())), len(years) - 1)
    return {"id": code, "name": t["meta"].get("INDICATOR_NAME") or (t["rows"][0][2] if t["rows"] else code), "note": t["meta"].get("SOURCE_NOTE"), "org": t["meta"].get("SOURCE_ORGANIZATION"),
            "years": [int(y) for y in years[lo:hi + 1]], "rows": {k: v[lo:hi + 1] for k, v in rows.items()}, "aggregates": {k: v[lo:hi + 1] for k, v in agg.items()}}


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    now = datetime.now(timezone.utc)
    fixture = {"wb": {}, "imf": {}, "wgi": {}}
    with report(NAME) as r:
        def say(text, limit=2300):
            r.log(clean(text)[:limit])

        def get(key):
            body = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            return gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body

        def listing(prefix, cap=40000):
            out, token = [], None
            while len(out) < cap:
                kw = {"Bucket": LIVE, "Prefix": prefix, "MaxKeys": 1000}
                if token:
                    kw["ContinuationToken"] = token
                page = s3.list_objects_v2(**kw)
                out += page.get("Contents", [])
                token = page.get("NextContinuationToken")
                if not token:
                    break
            return out

        r.heading("7060 - World Bank and IMF banks: what a world map of any indicator can draw, %s (read-only)" % now.isoformat(timespec="minutes"))

        r.section("1. The World Bank bank: its own state and catalogue")
        top = s3.list_objects_v2(Bucket=LIVE, Prefix=WB, Delimiter="/")
        say("folders: %s; files at the top: %s" % ([p["Prefix"][len(WB):] for p in top.get("CommonPrefixes", [])], [(o["Key"][len(WB):], o["Size"]) for o in top.get("Contents", [])]))
        state = json.loads(get(WB + "_state/state.json"))
        say("state: %s" % outline(state, many=12), 1500)
        have = state.get("have") or {}
        by = {}
        for v in have.values():
            by[v.get("status")] = by.get(v.get("status"), 0) + 1
        sizes = sorted(v.get("bytes") or 0 for v in have.values())
        checked = sorted(str(v.get("checked") or "") for v in have.values())
        say("indicators in the state: %d by status %s; bytes total %.2f GB, median %d, 90th percentile %d, largest %d; checked from %s to %s" % (
            len(have), by, sum(sizes) / 1e9, sizes[len(sizes) // 2] if sizes else 0, sizes[int(len(sizes) * 0.9)] if sizes else 0, sizes[-1] if sizes else 0, checked[0][:19] if checked else "", checked[-1][:19] if checked else ""))
        say("one entry: %s" % json.dumps(next(iter(have.items())))[:400])
        cat = json.loads(get(WB + "catalog.json.gz"))
        say("catalogue: %s" % outline(cat, many=12), 1200)
        inds = cat.get("indicators") or []
        say("first catalogue rows: %s" % json.dumps(inds[:3])[:900])
        keys = {}
        for x in inds:
            for k in x:
                keys[k] = keys.get(k, 0) + 1
        say("catalogue fields and how many rows carry each: %s" % keys)
        ids = set(x.get("id") for x in inds)
        say("catalogue ids %d; in the state %d; in both %d; in the state only %d" % (len(ids), len(have), len(ids & set(have)), len(set(have) - ids)))
        prefixes = {}
        for code in have:
            p = code.split(".")[0]
            prefixes[p] = prefixes.get(p, 0) + 1
        say("first parts of the codes, most common: %s" % sorted(prefixes.items(), key=lambda kv: -kv[1])[:40], 1500)
        src = listing(WB + "src/", cap=3000)
        say("first objects under src/: %s" % [(o["Key"][len(WB):], o["Size"], o["LastModified"].strftime("%Y-%m-%d")) for o in src[:5]])
        exts = {}
        for o in src:
            e = o["Key"].rsplit(".", 1)[-1]
            exts[e] = exts.get(e, 0) + 1
        say("of the first %d objects under src/: by ending %s" % (len(src), exts))

        r.section("2. Inside the files")
        rnd = random.Random(7)
        okc = sorted(k for k, v in have.items() if v.get("status") in ("ok", "have", "done", None) or (v.get("bytes") or 0) > 0)
        sample = [c for c in PICK if c in have] + rnd.sample(okc, 14)
        missing = [c for c in PICK if c not in have]
        say("asked for but not in the state: %s" % missing)
        spans, econ, empty, took = [], set(), 0, []
        for code in sample:
            t0 = time.time()
            try:
                raw = s3.get_object(Bucket=LIVE, Key=WB + "src/%s.zip" % code)["Body"].read()
            except Exception as exc:                 # noqa: BLE001
                say("%s: not read (%s)" % (code, type(exc).__name__))
                continue
            try:
                t = table_of(raw)
            except Exception as exc:                 # noqa: BLE001
                say("%s: %d bytes, not a zip that opens (%s); first bytes %r" % (code, len(raw), type(exc).__name__, raw[:80]))
                continue
            if not t["head"]:
                empty += 1
                say("%s: %d bytes, files %s, no data table; preamble %s" % (code, len(raw), t["files"], t["preamble"][:3]))
                continue
            d = doc_of(code, t)
            took.append(time.time() - t0)
            body = json.dumps(d, separators=(",", ":")).encode()
            n_last = sum(1 for v in d["rows"].values() if v and v[-1] is not None)
            last5 = max((sum(1 for v in d["rows"].values() if v[i] is not None), d["years"][i]) for i in range(max(0, len(d["years"]) - 6), len(d["years"]))) if d["years"] else (0, None)
            spans.append((code, d["years"][0] if d["years"] else None, d["years"][-1] if d["years"] else None, len(d["rows"]), len(d["aggregates"])))
            econ |= set(d["rows"])
            say("%s | %s | zip %d bytes, files %d | head %s ... %s | %d rows in the table, %d economies and %d aggregates with a figure | years %s-%s | in the last year %d economies, best of the last six years: %d in %s | "
                "document %d bytes (%d packed) | org: %s" % (code, d["name"][:70], len(raw), len(t["files"]), t["head"][:4], t["head"][-2:], len(t["rows"]), len(d["rows"]), len(d["aggregates"]),
                                                          d["years"][0] if d["years"] else None, d["years"][-1] if d["years"] else None, n_last, last5[0], last5[1], len(body), len(gzip.compress(body, 6)), (d.get("org") or "")[:90]), 1500)
            if code in PICK[:6]:
                fixture["wb"][code] = d
            if code == PICK[0]:
                say("its files: %s; preamble rows: %s; metadata fields: %s; the note: %s" % (t["files"], t["preamble"][:3], list(t["meta"].keys()), (t["meta"].get("SOURCE_NOTE") or "")[:300]), 1500)
                cm = t["countries"]
                regions, incomes = {}, {}
                for v in cm.values():
                    regions[v["region"] or "(none: an aggregate)"] = regions.get(v["region"] or "(none: an aggregate)", 0) + 1
                    incomes[v["income"] or "(none)"] = incomes.get(v["income"] or "(none)", 0) + 1
                say("its economies: %d by region %s; by income group %s" % (len(cm), regions, incomes), 1200)
                say("aggregates (no region): %s" % sorted(k for k, v in cm.items() if not v["region"]), 1200)
                fixture["wb_countries"] = cm
        if took:
            say("%d files opened and converted, %.0f ms each on average (read from the runner, not in the region); %d had no data table" % (len(took), 1000 * sum(took) / len(took), empty))
        say("economies with a figure in any sampled file: %d; codes the map's own table would need to know: %s" % (len(econ), sorted(econ)), 2600)

        r.section("3. The IMF bank")
        top = s3.list_objects_v2(Bucket=LIVE, Prefix=IMF, Delimiter="/")
        say("folders: %s; files at the top: %s" % ([p["Prefix"][len(IMF):] for p in top.get("CommonPrefixes", [])], [(o["Key"][len(IMF):], o["Size"]) for o in top.get("Contents", [])]))
        objs = listing(IMF)
        say("%d objects, %.2f GB; the largest: %s" % (len(objs), sum(o["Size"] for o in objs) / 1e9, [(o["Key"][len(IMF):], o["Size"], o["LastModified"].strftime("%Y-%m-%d")) for o in sorted(objs, key=lambda o: -o["Size"])[:14]]), 1800)
        say("those with WEO in the name: %s" % [(o["Key"][len(IMF):], o["Size"], o["LastModified"].strftime("%Y-%m-%d")) for o in objs if "WEO" in o["Key"].upper()], 1500)
        say("state and catalogue files: %s" % [(o["Key"][len(IMF):], o["Size"]) for o in objs if "_state" in o["Key"] or "catalog" in o["Key"].lower()][:12], 1200)
        weo = None
        for key in (IMF + "src/WEO.xml.gz", IMF + "src/WEO.xml"):
            try:
                weo = get(key)
                say("%s: %d bytes unpacked" % (key, len(weo)))
                break
            except Exception as exc:                 # noqa: BLE001
                say("%s: not read (%s)" % (key, type(exc).__name__))
        if weo:
            text = weo.decode("utf-8", "replace")
            say("it begins: %s" % text[:1500].replace("\n", " "), 1700)
            tags = {}
            for m in re.finditer(r"<([A-Za-z_][\w:.-]*)", text):
                tags[m.group(1)] = tags.get(m.group(1), 0) + 1
            say("its tags: %s" % sorted(tags.items(), key=lambda kv: -kv[1])[:20])
            series = re.findall(r"<(?:\w+:)?Series\b([^>]*)>", text)
            say("series: %d; the first three: %s" % (len(series), series[:3]), 1500)
            attrs = {}
            for sx in series:
                for k, v in re.findall(r'([\w:.-]+)="([^"]*)"', sx):
                    attrs.setdefault(k, {}).setdefault(v, 0)
                    attrs[k][v] += 1
            for k, vals in attrs.items():
                say("series attribute %s: %d values; %s" % (k, len(vals), sorted(vals.items(), key=lambda kv: -kv[1])[:60] if len(vals) <= 400 else list(vals)[:30]), 2600)
            obs = re.findall(r"<(?:\w+:)?Obs\b([^>]*)/?>", text[:400000])
            say("first observations: %s" % obs[:4], 900)
            periods = re.findall(r'TIME_PERIOD="([^"]+)"', text)
            say("observations: %d; periods from %s to %s" % (len(periods), min(periods) if periods else None, max(periods) if periods else None))
            oattr = {}
            for o in obs[:20000]:
                for k, _ in re.findall(r'([\w:.-]+)="([^"]*)"', o):
                    oattr[k] = oattr.get(k, 0) + 1
            say("observation attributes (first 20,000): %s" % oattr)
            # a cut of four indicators, whatever the names of the attributes turn out to be
            ind_attr = next((k for k in ("INDICATOR", "WEO_SUBJECT", "CONCEPT", "SERIES") if k in attrs), None)
            area_attr = next((k for k in ("REF_AREA", "COUNTRY", "AREA") if k in attrs), None)
            if ind_attr and area_attr:
                want = [c for c in ("NGDP_RPCH", "PCPIPCH", "GGXWDG_NGDP", "BCA_NGDPD", "LUR", "NGDPD", "GGXCNL_NGDP", "NGDPDPC") if c in attrs[ind_attr]]
                say("of the indicators a map would lead with, the file has: %s (of %d indicators)" % (want, len(attrs[ind_attr])))
                for blk in re.finditer(r"<(?:\w+:)?Series\b([^>]*)>(.*?)</(?:\w+:)?Series>", text, re.S):
                    a = dict(re.findall(r'([\w:.-]+)="([^"]*)"', blk.group(1)))
                    if a.get(ind_attr) in want[:5]:
                        pts = re.findall(r'TIME_PERIOD="([^"]+)"[^>]*?OBS_VALUE="([^"]*)"', blk.group(2)) or [(p, v) for v, p in re.findall(r'OBS_VALUE="([^"]*)"[^>]*?TIME_PERIOD="([^"]+)"', blk.group(2))]
                        fixture["imf"].setdefault(a[ind_attr], {})[a[area_attr]] = {"attrs": {k: v for k, v in a.items() if k not in (ind_attr, area_attr)}, "obs": pts}
                for code, rows in fixture["imf"].items():
                    us = rows.get("USA") or rows.get("US") or rows.get("111") or next(iter(rows.values()))
                    say("%s: %d areas; one area's attributes %s; its last observations %s" % (code, len(rows), us["attrs"], us["obs"][-9:]), 1200)
                say("areas of the first indicator: %s" % sorted(next(iter(fixture["imf"].values())).keys()) if fixture["imf"] else "none", 2600)
        flows = [o for o in objs if "/src/" in o["Key"]]
        say("files under src/: %d; a sample of names: %s" % (len(flows), sorted(o["Key"][len(IMF) + 4:] for o in flows)[:80]), 2600)

        r.section("4. The governance bank (WGI)")
        objs = listing(WGI, cap=4000)
        say("%d objects (first 4,000), %.1f MB; first: %s" % (len(objs), sum(o["Size"] for o in objs) / 1e6, [(o["Key"][len(WGI):], o["Size"]) for o in objs[:6]]))
        ser = [o["Key"] for o in objs if "/series/" in o["Key"]]
        kinds = {}
        for k in ser:
            ind = k.rsplit("/", 1)[-1].rsplit("_", 1)[0]
            kinds[ind] = kinds.get(ind, 0) + 1
        say("series files by indicator: %s" % kinds, 1500)
        if ser:
            one = json.loads(get(ser[0]))
            say("one series file: %s" % outline(one), 1200)
            fixture["wgi"][ser[0].rsplit("/", 1)[-1]] = one
        others = [o["Key"][len(WGI):] for o in objs if "/series/" not in o["Key"]]
        say("other files: %s" % others[:20])

        packed = gzip.compress(json.dumps(fixture, separators=(",", ":"), sort_keys=True).encode(), 9)
        b64 = base64.b64encode(packed).decode()
        r.lines.append("<!-- FIXTURE world-data %d bytes" % len(packed))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("FIXTURE-END -->")
        r.kv(indicators=len(have), fixture_bytes=len(packed))
        r.ok("audit complete; nothing was changed")


if __name__ == "__main__":
    main()
