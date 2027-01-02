#!/usr/bin/env python3
"""ops 7259 - read only, re-runnable: the two new plumbing engines and the OFR bank's wider refresh, run from the checkout.

1. justhodl-plumbing-sources asks its two publishers (four requests) and reads the files - a dry run on a bucket that
   refuses writes;
2. the OFR bank's refresh is asked, as a dry run, for the three hedge-fund-monitor datasets it did not keep level
   (tff, scoos, fpf): do they answer, how many series, how many are behind in the bank;
3. justhodl-plumbing-gauges builds its document from the bank's documents as (1) made them, the OFR series as the
   refresh in (2) would leave them, and the Treasury yields the resolver serves; every gauge is printed.
Nothing is written to the bucket; no Lambda is run. The built document travels in this report as a DATA block.
"""
from pathlib import Path
import base64
import gzip
import importlib.util
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
SRC_S = ROOT / "aws" / "lambdas" / "justhodl-plumbing-sources" / "source"
SRC_G = ROOT / "aws" / "lambdas" / "justhodl-plumbing-gauges" / "source"
SRC_O = ROOT / "aws" / "lambdas" / "justhodl-ofr-stfm" / "source"
sys.path.insert(0, str(SRC_S))
sys.path.insert(0, str(SRC_G))
NAME = "ops_7259_plumbing_dry_run"
BUCKET = "justhodl-dashboard-live"
HF_BASE = "https://data.financialresearch.gov/hf/v1"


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

        r.heading("ops 7259 - the plumbing engines from the checkout, writing nothing (read only)")
        SL = load("plumbing_sources_lambda", SRC_S / "lambda_function.py")
        GL = load("plumbing_gauges_lambda", SRC_G / "lambda_function.py")
        R = load("ofr_refresh", SRC_O / "ofr_refresh.py")
        import gauge_math as G
        import gauges as B

        r.section("1. the bank asks its two publishers")
        kept = {}

        def fetch(url):
            raw = SL.ask(url)
            kept[url] = raw
            return raw
        out = SL.run(ro, fetch, dry=True, log=lambda line: r.log(clean(line)[:900]))
        check(out["ok"] and all(v["ok"] for v in out["sources"].values()), "both sources read: %s" % json.dumps(out["sources"]))
        check(len(kept) == 4, "four requests, %s bytes" % format(sum(len(v) for v in kept.values()), ","))
        now = out["at"]
        rde, _ = SL.build_rde(lambda u: kept[u], now)
        dlod, _ = SL.build_dlod(lambda u: kept[u], now, pause=0)
        r.log("reserve demand elasticity: %d estimates %s .. %s; newest middle %s, 16th-84th %s .. %s, 2.5th-97.5th %s .. %s; %s" % (
            rde["n"], rde["first"], rde["last"], rde["cols"]["p50"][-1], rde["cols"]["p16"][-1], rde["cols"]["p84"][-1], rde["cols"]["p2_5"][-1], rde["cols"]["p97_5"][-1], rde.get("updated")))
        r.log("daylight overdrafts: %d periods %s .. %s; newest peak $%sm, average $%sm; quarters %s .. %s" % (
            dlod["n"], dlod["first"], dlod["last"], dlod["cols"]["peak"][-1], dlod["cols"]["avg"][-1], dlod["quarterly"]["peak"]["dates"][0], dlod["quarterly"]["peak"]["dates"][-1]))

        r.section("2. the OFR bank's refresh, asked for the whole hedge fund monitor")
        import urllib.request

        def ofr_fetch(url):
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "JustHodl-ops/1.0 (ofr bank dry run)", "Accept-Encoding": "gzip"}), timeout=120) as resp:
                return resp.read()
        state = json.loads(s3.get_object(Bucket=BUCKET, Key="data/warm/ofr-hfm/state.json")["Body"].read())
        known = dict(state.get("series") or {})
        fresh = {}

        def keep_fetch(url):
            raw = ofr_fetch(url)
            for m, body in R.series_of(json.loads(R.unzip(raw))).items():
                fresh[m] = body
            return raw
        run = R.refresh(keep_fetch, None, known, HF_BASE, R.HF_DATASETS, now, "data/warm/ofr-hfm/series/", layout="raw", dry_run=True, log=lambda line: r.log(clean(line)[:300]))
        r.log("datasets: %s" % json.dumps(run["datasets"]))
        r.log("newest dates among the series: %s; would write %d, unchanged %d, shrank %d, failed %d" % (run["newest"], run["written"], run["unchanged"], len(run["shrank"]), len(run["failed"])))
        check(all(not row.get("error") and row["series"] > 0 for row in run["datasets"].values()) and R.HF_DATASETS == ("ficc", "tff", "scoos", "fpf"),
              "all four datasets answer: %s" % {k: v["series"] for k, v in run["datasets"].items()})
        check(len(fresh) >= len(state.get("catalog") or []) - 5, "the four datasets carry %d series; the bank's catalog lists %d" % (len(fresh), len(state.get("catalog") or [])))
        behind = 0
        for m in GL.MNEMONICS:
            try:
                raw = s3.get_object(Bucket=BUCKET, Key=GL.OFR_SERIES % m)["Body"].read()
                doc = json.loads(gzip.decompress(raw))
                banked = R.newest(doc.get(m) or {})
            except Exception as e:  # noqa: BLE001
                banked = (None, 0)
            source = R.newest(fresh.get(m) or {})
            behind += 1 if (source[0] or "") > (banked[0] or "") else 0
            r.log("    %-44s banked to %s (%d), the source to %s (%d)" % (m, banked[0], banked[1], source[0], source[1]))
        r.log("of the %d series the gauges read, %d are behind the source in the bank today" % (len(GL.MNEMONICS), behind))
        check(all(m in fresh for m in GL.MNEMONICS), "every series the gauges read is in the source's answer")

        r.section("3. the gauges, built as they will be once the banks have run")
        cmt, missing = {}, []
        for sid, _ in G.MATURITIES:
            try:
                cmt[sid] = GL.yields(sid)
            except Exception as e:  # noqa: BLE001
                missing.append("%s %s" % (sid, type(e).__name__))
        check(not missing and len(cmt) == 11, "eleven Treasury par yields served by the resolver%s" % ("" if not missing else " - missing " + ", ".join(missing)))
        inputs = {"rde": rde, "dlod": dlod, "ofr": {m: fresh[m] for m in GL.MNEMONICS if m in fresh}, "curve": G.curve_errors(cmt)}
        doc = B.build(inputs, now)
        doc.update(engine=GL.ENGINE, version=GL.VERSION, inputs_missing=missing)
        body = json.dumps(doc, separators=(",", ":")).encode()
        h = doc["headline"]
        check(doc["n"] == 13 and not doc["left_out"], "thirteen gauges built (%s bytes); counts %s" % (format(len(body), ","), h["counts"]))
        check(not h["late"], "no gauge reads an input older than its publisher's own rhythm allows%s" % ("" if not h["late"] else ": late " + ", ".join(h["late"])))
        for g in doc["gauges"]:
            n = g["now"]
            r.log("    %-14s %-52s %s: %s %s | %s%s%s | %d alarms; furthest %s on %s" % (
                g["id"], g["name"][:52], n["date"], n["value"], g["unit"], n["level"].upper(), "" if n["x"] is None else " %sx normal" % n["x"],
                "" if n["rank"] is None else " rank %s" % n["rank"], len(g["alarms"]), g["record"]["value"], g["record"]["date"]))
        r.log("above normal now: %s" % ([(a["name"], a["level"]) for a in h["above_normal"]] or "none"))
        for g in doc["gauges"]:
            if len(g["dates"]) != len(g["grade"]) or g["dates"] != sorted(set(g["dates"])):
                check(False, "%s: dates and grades do not line up" % g["id"])
        text = base64.b64encode(gzip.compress(body, 9)).decode()
        r.lines.append("<!-- DATA plumbing-gauges.json.gz %d bytes" % len(body))
        r.lines.extend(text[i:i + 160] for i in range(0, len(text), 160))
        r.lines.append("DATA-END -->")
        r.kv(failures=len(fails), gauges=doc["n"], worst=h["worst"], bytes=len(body))


if __name__ == "__main__":
    main()
