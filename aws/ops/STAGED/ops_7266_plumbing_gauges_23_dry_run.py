#!/usr/bin/env python3
"""ops 7266 - read only, re-runnable: justhodl-plumbing-gauges 1.1.0 run from the checkout as a dry run.

Khalid, 2026-12-06: "now put a chart for every single metric at the top of the page dating back as far as that metric
goes and also put a chart that combines all of them and improve the visual that sum up all of them. also i think you
should add DXY, and ice bank of america semi worst from fred , also btp bund", then "also add united states repo rate,
overnight spike signal stress and 4 week treasury secondary market a huge spide signal stress , german 10 year minus
italian 10 year, Claims on euro-area residents in foreign currency".

The engine's own run() on a bucket that refuses writes: it reads the warehouse (the bank's two documents, the OFR
series, the repo board's two histories, the two official ten-year yield files, the dollar-shortage document) and the
series the resolver serves, and builds the document with ten more gauges and the month-by-month combined view. Nothing
is written; no Lambda is run. The built document travels in this report as a DATA block.
"""
from pathlib import Path
import base64
import gzip
import importlib.util
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
SRC = ROOT / "aws" / "lambdas" / "justhodl-plumbing-gauges" / "source"
sys.path.insert(0, str(SRC))
NAME = "ops_7266_plumbing_gauges_23_dry_run"
NEW = ("repo_spike", "bill4w", "dxy", "ig_ytw", "hy_ytw", "ccc_ytw", "eurohy_ytw", "em_ytw", "btp_bund", "fx_claims")


def load(name, path=None):
    path = path or (ROOT / "aws" / "ops" / "STAGED" / next(p.name for p in (ROOT / "aws" / "ops" / "STAGED").glob(name + "_*.py")))
    spec = importlib.util.spec_from_file_location(name, str(path))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    return re.sub(r"\b[A-Za-z0-9_\-]{48,}\b", "<long token>", text).replace("\n", " ")


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    ro = load("ops_7224").ReadOnly(s3)
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:900])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7266 - the plumbing gauges 1.1.0 from the checkout, writing nothing (read only)")
        GL = load("plumbing_gauges_lambda", SRC / "lambda_function.py")
        started = time.time()
        out, doc = GL.run(ro, dry=True, log=lambda line: r.log(clean(line)[:1200]))
        took = time.time() - started
        body = json.dumps(doc, separators=(",", ":")).encode()
        packed = gzip.compress(body, 9)
        h = doc["headline"]
        r.section("1. the run")
        check(out["ok"] and out["dry_run"] and GL.VERSION == "1.1.0" and doc["contract"] == "plumbing-gauges.v2", "dry run of version %s, contract %s, in %.0f s" % (GL.VERSION, doc["contract"], took))
        check(doc["n"] == 23 and not doc["left_out"], "twenty-three gauges built (%s bytes, %s packed); counts %s%s" % (
            format(len(body), ","), format(len(packed), ","), h["counts"], "" if not doc["left_out"] else "; left out " + ", ".join(doc["left_out"])))
        check(not doc["inputs_missing"], "every input was read%s" % ("" if not doc["inputs_missing"] else ": missing " + "; ".join(doc["inputs_missing"])))
        check(not h["late"], "no gauge reads an input older than its publisher's own rhythm allows%s" % ("" if not h["late"] else ": late " + ", ".join(h["late"])))
        ids = [g["id"] for g in doc["gauges"]]
        check(all(k in ids for k in NEW), "the ten new gauges are in the document: %s" % ", ".join(k for k in NEW if k in ids))
        check(took < 200, "the run fits the engine's 300 s with room: %.0f s" % took)

        r.section("2. every gauge")
        for g in doc["gauges"]:
            n = g["now"]
            r.log("    %-14s %-7s %-50s %s: %s %s | %s%s%s | %d readings since %s; %d alarms; furthest %s on %s" % (
                g["id"], g["mode"], g["name"][:50], n["date"], n["value"], g["unit"], n["level"].upper(), "" if n["x"] is None else " %sx normal" % n["x"],
                "" if n.get("pace") is None else " pace %s%%" % n["pace"], g["n"], g["first"], len(g["alarms"]), g["record"]["value"], g["record"]["date"]))
            if len(g["dates"]) != len(g["grade"]) or g["dates"] != sorted(set(g["dates"])):
                check(False, "%s: dates and grades do not line up" % g["id"])
        r.log("above normal now: %s" % ([(a["name"], a["level"]) for a in h["above_normal"]] or "none"))
        btp = next((g for g in doc["gauges"] if g["id"] == "btp_bund"), None)
        if btp:
            r.log("BTP-Bund: %s" % clean(btp["attribution"])[:400])
            check(btp["last"] >= "2026-12-01", "BTP-Bund runs past the end of its banked history, to %s" % btp["last"])

        r.section("3. the combined view")
        c = doc["combined"]
        check(len(c["months"]) == len(c["have"]) == len(c["extreme"]) and all(len(c["grade"][k]) == len(c["months"]) for k in ids), "%d months %s .. %s, one row for each of the %d gauges" % (
            len(c["months"]), c["months"][0], c["months"][-1], len(c["grade"])))
        for m in ("1998-10", "2001-09", "2008-10", "2011-11", "2019-09", "2020-03", "2022-10", "2023-03", c["months"][-2], c["months"][-1]):
            if m in c["months"]:
                i = c["months"].index(m)
                r.log("    %s: %2d gauges with a record | elevated %2d, high %2d, extreme %2d" % (m, c["have"][i], c["elevated"][i], c["high"][i], c["extreme"][i]))
        check(c["have"][-1] == doc["n"], "every gauge still stands in the newest month (%d of %d)" % (c["have"][-1], doc["n"]))

        text = base64.b64encode(packed).decode()
        r.lines.append("<!-- DATA plumbing-gauges-v2.json.gz %d bytes" % len(body))
        r.lines.extend(text[i:i + 160] for i in range(0, len(text), 160))
        r.lines.append("DATA-END -->")
        r.kv(failures=len(fails), gauges=doc["n"], worst=h["worst"], bytes=len(body), seconds=round(took))


if __name__ == "__main__":
    main()
