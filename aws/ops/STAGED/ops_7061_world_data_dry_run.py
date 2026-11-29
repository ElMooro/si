#!/usr/bin/env python3
"""ops 7061 - DRY RUN of the world-data engine against the live banks (READ-ONLY).

Khalid, 2026-11-29: "World Bank and IMF data (data.html) - pick any indicator ... and see the world".
The engine (aws/lambdas/justhodl-world-data) turns the World Bank bank's zips and the IMF bank's World Economic Outlook
file into one small document per indicator.  This op runs the engine's own code on the runner, through a bucket wrapper
that refuses every write:
  - the handler with {"dry_run": true} on a sample of the World Bank's indicators: time, sizes, what has no figure;
  - the documents of the indicators a page would open with, checked against the files they are cut from;
  - the IMF file whole: which indicators get a document, which do not and why, its groups, its dates;
  - what the IMF bank's own state says of that file (how fresh it is);
  - embeds a cut of real documents (FIXTURE) so the page is built and tested against them.
Nothing is deployed, invoked or written.  Re-runnable.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import json
import random
import re
import resource
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7061_world_data_dry_run"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
SRC = ROOT / "aws" / "lambdas" / "justhodl-world-data" / "source"
SAMPLE = 600
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


class ReadOnly:
    """The live bucket for reading; a write is a fault in this op."""

    def __init__(self, client):
        self.client, self.reads = client, 0

    def get_object(self, **kw):
        self.reads += 1
        return self.client.get_object(**kw)

    def head_object(self, **kw):
        return self.client.head_object(**kw)

    def put_object(self, **kw):
        raise RuntimeError("a dry run writes nothing: %s" % kw.get("Key"))


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    now = datetime.now(timezone.utc)
    fails = []
    sys.path.insert(0, str(SRC))
    import wd_build as B
    import lambda_function as L
    raw = boto3.client("s3", region_name=REGION, config=Config(max_pool_connections=80))
    ro = ReadOnly(raw)
    L.s3 = ro
    with report(NAME) as r:
        def say(text, limit=2300):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:2300])
            if not ok:
                fails.append(text)
            return ok

        r.heading("7061 - world data: dry run on the live banks, %s (read-only)" % now.isoformat(timespec="minutes"))

        r.section("1. The handler, dry, on a sample of the World Bank's indicators")
        t0 = time.time()
        out = L.lambda_handler({"dry_run": True, "limit": SAMPLE}, None)
        t1 = time.time()
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0
        check(out.get("dry_run") is True and out["converted"] == SAMPLE and out["waiting"] == out["bank_indicators"] >= 20000,
              "the handler ran dry in %.1f s, peak memory %.0f MB: %s" % (t1 - t0, peak, json.dumps(out)[:900]))
        per = (t1 - t0) / max(1, SAMPLE)
        say("from the runner (outside the region, %d at a time): %.0f ms an indicator all told, so %d would take about %.0f minutes here; inside the region the reads are several times faster" % (
            L.WORKERS, per * 1000, out["bank_indicators"], per * out["bank_indicators"] / 60.0))
        check(out["errors"] + out["to_try_again"] == 0, "no file of the sample failed to open (%d did not open, %d reads failed on the way; %d have no figure for any economy)" % (out["errors"], out["to_try_again"], out["empty"]))

        r.section("2. The documents a page would open with, against the files they are cut from")
        bank = json.loads(L._get(L.WB_BANK + "_state/state.json"))["have"]
        want = [i for g in B.FEATURED if g[1] == "wb" for i in g[2]]
        missing = [c for c in want if c not in bank]
        check(not missing, "every World Bank indicator of the short list is in the bank (%d; missing %s)" % (len(want), missing))
        rnd = random.Random(11)
        extra = rnd.sample(sorted(bank), 60)
        docs, rows, kinds, sizes, none = {}, [], {}, [], []
        places = B.places_of(B.wb_table(raw.get_object(Bucket=LIVE, Key="%ssrc/%s.zip" % (L.WB_BANK, B.REFERENCE))["Body"].read()))
        say("the World Bank's main table of economies, from %s: %d rows with a region" % (B.REFERENCE, len(places)))
        for code in [c for c in want if c in bank] + extra + ["WP_time_10.6", "BN.KLT.DINV.CD.DRS", "DT.TDS.MLTC.PRVG.CD", "5.2.14_ETH.BAS.AID.SIDA", "C2.7c", "EP.CPI.2007", "SG.VAW.5559.ME.ZS"]:
            if code not in bank:
                continue
            table = B.wb_table(raw.get_object(Bucket=LIVE, Key="%ssrc/%s.zip" % (L.WB_BANK, code))["Body"].read())
            doc = B.wb_doc(code, table, None, places)
            own = B.wb_doc(code, table)
            seen = {}
            for row in table["rows"]:
                seen[row[1]] = seen.get(row[1], 0) + 1
            twice = {k: v for k, v in seen.items() if v > 1}
            hd = [h.strip() for h in (table["head"] or [])]
            hdup = sorted(set(h for h in hd if h and hd.count(h) > 1))
            if twice or hdup or (doc is None) != (own is None) or (doc and own and len(doc["rows"]) != len(own["rows"])):
                say("%s: rows printed more than once %s; headings printed more than once %s; economies by the file's own table %s, by the main table %s; the file's own table has %d rows, %d with a region" % (
                    code, dict(list(twice.items())[:6]), hdup[:6], len(own["rows"]) if own else 0, len(doc["rows"]) if doc else 0, len(table["places"]), sum(1 for v in table["places"].values() if v[1])), 900)
            if doc is None:
                withfig = [row[1] for row in table["rows"] if any((c or "").strip() for c in row[4:])]
                none.append(code)
                say("%s has no document: %d rows in its table, %d with any figure (%s); head %s ... %s" % (code, len(table["rows"]), len(withfig), withfig[:12], (table["head"] or [])[:5], (table["head"] or [])[-3:]), 700)
                continue
            body = json.dumps(doc, separators=(",", ":")).encode()
            sizes.append((len(gzip.compress(body, 6)), len(body), code))
            kinds[doc["freq"]] = kinds.get(doc["freq"], 0) + 1
            rows.append(B.index_row(doc, "wb/%s.json" % B.safe(code)))
            pl = B.places_of(table)
            if len(pl) > len(places):
                places = pl
            # the document's figures are the file's own cells
            head = [h.strip() for h in table["head"]]
            col = {}
            for i, h in enumerate(head):
                if i >= 4 and h not in col:
                    col[h] = i
            best = {}
            for row in table["rows"]:                        # a code printed twice: the row with the most figures is the one to compare
                n = sum(1 for c in row[4:] if (c or "").strip())
                if row[1] not in best or n > best[row[1]][0]:
                    best[row[1]] = (n, row)
            bad, shown = 0, []
            for key, (_, row) in best.items():
                vals = doc["rows"].get(key) or doc["others"].get(key)
                if not vals:
                    continue
                for i, p in enumerate(doc["periods"]):
                    cell = row[col[p]].strip() if col[p] < len(row) else ""
                    num = B.number(cell)
                    if (vals[i] is None) != (num is None) or (num is not None and abs(num - vals[i]) > 1e-9 * max(1.0, abs(vals[i]))):
                        bad += 1
                        if len(shown) < 4:
                            shown.append((key, p, cell, vals[i]))
            if bad:
                check(False, "%s: %d cells differ from the file, such as (economy, period, the file's cell, the document's figure) %s" % (code, bad, shown))
            if code in want:
                docs["wb:" + code] = doc
                say("%s | %s | %s %s-%s | %d economies, %d others | best of the newest: %d in %s | %s | %d bytes (%d packed)" % (
                    code, doc["name"][:60], doc["freq"], doc["periods"][0], doc["periods"][-1], doc["counts"]["economies"], doc["counts"]["others"], doc["counts"]["best"], doc["counts"]["best_period"],
                    (doc["database"] or "")[:40], len(body), sizes[-1][0]), 600)
        check(not [x for x in fails if "cells differ" in x], "every figure of %d documents equals its file's cell, and every empty cell stayed empty" % len(rows))
        sizes.sort(reverse=True)
        say("of %d documents: by frequency %s; packed sizes largest %s, median %d bytes; %d files had no figure for any economy (%s)" % (len(rows), kinds, sizes[:3], sizes[len(sizes) // 2][0], len(none), none[:8]))
        unknown = sorted(k for k in places if not re.match(r"^[A-Z]{3}$", k))
        say("the World Bank's table of economies: %d rows with a region; codes that are not three letters: %s" % (len(places), unknown))

        r.section("3. The IMF's World Economic Outlook file, whole")
        head = raw.head_object(Bucket=LIVE, Key=L.IMF_FILE)
        t2 = time.time()
        text = L._get(L.IMF_FILE).decode("utf-8", "replace")
        idocs, skipped, hdr = B.imf_docs(text)
        t3 = time.time()
        say("kept by the bank on %s, %d bytes packed, %d unpacked; read and cut in %.1f s; the data set says: published %s, updated %s, %s" % (
            head["LastModified"].isoformat(timespec="minutes"), head["ContentLength"], len(text), t3 - t2, hdr.get("publication_date"), hdr.get("update_date"), hdr.get("flow")))
        check(len(idocs) >= 40, "%d indicators get a document: %s" % (len(idocs), ", ".join("%s %d" % (d["id"], d["counts"]["economies"]) for d in idocs)))
        named_thin = {k: v for k, v in skipped.items() if k in B.IMF_NAMES}
        unnamed = {k: v for k, v in skipped.items() if k not in B.IMF_NAMES}
        say("left out because under %d areas have it: %s" % (B.IMF_MIN_AREAS, named_thin))
        check(max(unnamed.values() or [0]) < B.IMF_MIN_AREAS, "no indicator with %d areas or more goes without a name (unnamed and left out: %s)" % (B.IMF_MIN_AREAS, sorted(unnamed.items(), key=lambda kv: -kv[1])[:40]))
        groups = sorted(set(k for d in idocs for k in d["others"]))
        check(all(k in B.IMF_GROUPS for k in groups), "every group in the file has a name in the engine's table: %s" % groups)
        areas = sorted(set(k for d in idocs for k in d["rows"]))
        say("areas: %d; not in the World Bank's table of economies: %s" % (len(areas), [a for a in areas if a not in places]))
        scales = {d["id"]: d["scale"] for d in idocs if d["scale"]}
        say("scales (figures are in 10^n): %s" % scales)
        for d in idocs:
            if d["id"] in ("PCPIPCH", "NGDP_RPCH", "GGXWDG_NGDP", "GGXCNL_NGDP", "BCA_NGDPD", "LUR", "NGDPD", "NGDPDPC", "PPPSH", "LP"):
                docs["imf:" + d["id"]] = d
                rows.append(B.index_row(d, "imf/%s.json" % B.safe(d["id"])))
        us = next(d for d in idocs if d["id"] == "GGXWDG_NGDP")
        say("United States, gross debt %% of GDP: %s" % list(zip(us["periods"][-9:], us["rows"]["USA"][-9:])))
        text_all = json.dumps(idocs)
        check("\x40" not in text_all and "CONTACT" not in text_all, "nothing of the file's header but its dates and its name is in the documents")
        del text

        r.section("4. How fresh the IMF bank's file is")
        try:
            st = json.loads(L._get("data/warm/imf-full/_state/state.json"))
            say("the IMF bank's state: keys %s" % sorted(st.keys())[:20])
            for key in ("have", "flows", "done", "files"):
                sub = st.get(key)
                if isinstance(sub, dict):
                    for name in ("WEO", "WEO_2026_APR_VINTAGE", "WEO_2025_OCT_VINTAGE"):
                        if name in sub:
                            say("%s[%s]: %s" % (key, name, json.dumps(sub[name])[:500]))
            say("other fields: %s" % json.dumps({k: v for k, v in st.items() if not isinstance(v, (dict, list))})[:700])
        except Exception as exc:                         # noqa: BLE001
            say("the IMF bank's state could not be read: %s" % type(exc).__name__)
        probe = raw.list_objects_v2(Bucket=LIVE, Prefix="data/warm/imf-full/_probe/", MaxKeys=30).get("Contents", [])
        say("under _probe/: %s" % [(o["Key"].rsplit("/", 1)[-1], o["Size"], o["LastModified"].strftime("%Y-%m-%d")) for o in probe])
        try:
            man = json.loads(L._get("data/warm/imf-full/manifest.json"))
            say("the IMF bank's manifest: %s" % json.dumps(man)[:600])
        except Exception as exc:                         # noqa: BLE001
            say("no manifest read: %s" % type(exc).__name__)

        r.section("5. What the index would say")
        feat = B.featured(rows)
        say("the short list: %s" % "; ".join("%s (%d)" % (g["title"], len(g["items"])) for g in feat))
        check(sum(len(g["items"]) for g in feat) >= 40, "the short list has %d indicators with a document" % sum(len(g["items"]) for g in feat))
        est = sum(s[0] for s in sizes) / max(1, len(sizes))
        say("a sample document is %.0f bytes packed on average: about %.2f GB for all %d (the bank's zips are 0.47 GB)" % (est, est * len(bank) / 1e9, len(bank)))

        fixture = {"docs": docs, "places": places, "featured": feat, "cols": B.INDEX_COLS, "rows": rows}
        blob = json.dumps(fixture, separators=(",", ":"), sort_keys=True)
        check("\x40" not in blob, "the cut embedded here carries no address-shaped text")
        packed = gzip.compress(blob.encode(), 9)
        b64 = base64.b64encode(packed).decode()
        r.lines.append("<!-- FIXTURE world-data-docs %d bytes" % len(packed))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("FIXTURE-END -->")
        r.kv(failed_checks=len(fails), bank_indicators=out["bank_indicators"], sample=SAMPLE, sample_seconds=round(t1 - t0, 1), imf_indicators=len(idocs), peak_mb=int(peak), fixture_bytes=len(packed))
        print("EXIT: %d failed" % len(fails))
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("the world-data engine can go live")


if __name__ == "__main__":
    main()
