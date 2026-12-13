#!/usr/bin/env python3
"""ops 7732 (rerun of 7122, Khalid 2026-12-13 20:57 UTC: did the free ETF flows subscription get approved?) - ask justhodl-etf-global to LOOK at what AWS Data Exchange holds for the account (one invocation, {"probe": true}).

The ops runner may not read Data Exchange (the sealed guardrails); the engine's role may (ops 7120). So the look is the
engine's: this op starts the function ONCE with {"probe": true} - a run by hand, to be told to Khalid - waits for its
answer and prints it. In that mode the function writes nothing anywhere: it lists the entitled data sets, their
revisions and newest files, and reads the head of the newest files (column names, two rows without identifiers).
It can be run again; each run is one more invocation by hand of a function that writes nothing.
"""
from pathlib import Path
import io
import json
import re
import sys
import urllib.request
import zipfile

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7732_etf_global_entitlement_recheck"
FN = "justhodl-etf-global"
MODULES = ("lambda_function.py", "eg_read.py")
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+|X-Amz-[A-Za-z-]+=|Signature=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"https?://\S+"), "[address]"), (re.compile(r"\b[0-9a-fA-F]{32,}\b"), "[hex]")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def mb(n):
    return "%.1f MB" % ((n or 0) / 1e6)


def main():
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=640, connect_timeout=10, retries={"max_attempts": 0}))
    fails = []
    with report(NAME) as r:
        def say(text, limit=1900):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:900])
            if not ok:
                fails.append(text)
            return ok

        r.heading("7732 - justhodl-etf-global looks at what AWS Data Exchange holds for the account (one invocation, nothing written)")
        cfg = lam.get_function_configuration(FunctionName=FN)
        with urllib.request.urlopen(lam.get_function(FunctionName=FN)["Code"]["Location"], timeout=60) as resp:
            zf = zipfile.ZipFile(io.BytesIO(resp.read()))
        src = ROOT / "aws/lambdas" / FN / "source"
        same = [m for m in MODULES if m in zf.namelist() and zf.read(m).decode("utf-8") == (src / m).read_text(encoding="utf-8")]
        if not check(len(same) == len(MODULES) and cfg.get("State") == "Active", "the function holds the repo's %d modules, byte for byte (%s MB, %s s)" % (len(MODULES), cfg.get("MemorySize"), cfg.get("Timeout"))):
            sys.exit(1)
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=json.dumps({"probe": True}).encode())
        out = json.loads(resp["Payload"].read() or b"{}")
        if resp.get("FunctionError"):
            say("the function failed: %s" % json.dumps({k: (str(v)[:300] if k != "stackTrace" else "...") for k, v in out.items()}))
            check(False, "the probe ran to its end")
            sys.exit(1)
        say("ONE invocation by hand, {\"probe\": true}: version %s, %s s, writes %s" % (out.get("version"), out.get("seconds"), out.get("writes")))
        r.section("1. Entitled")
        say("regions asked: %s" % out.get("regions"))
        say("products: %s" % out.get("products"))
        sets = out.get("data_sets") or []
        names = " | ".join(s_["name"] for s_ in sets)
        refused = {k: v for k, v in (out.get("regions") or {}).items() if not isinstance(v, int)}
        check(not refused, "Data Exchange answered the engine's role in every region asked%s" % ("" if not refused else ": NOT in %s" % refused))
        (r.ok if len(sets) >= 3 else r.warn)( "the account is entitled to %d data sets" % len(sets))
        have = {k: bool(re.search(pat, names, re.I)) for k, pat in (("flows", r"fund\s*flow"), ("constituents", r"constituent"), ("profiles", r"industry|profile"))}
        (r.ok if all(have.values()) else r.warn)( "all three of ETF Global's products are there: flows %s, constituents %s, profiles %s" % (have["flows"], have["constituents"], have["profiles"]))
        r.section("2. The data sets, their revisions and newest files")
        for s_ in sets:
            say("%-40s %-12s %s: %s revisions%s, %s to %s; the newest five %s" % (s_["name"][:40], s_.get("kind"), s_.get("region"), s_.get("revisions"), " (and more)" if s_.get("more_revisions") else "",
                                                                             s_.get("first"), s_.get("newest"), s_.get("newest_five")))
            if s_.get("revisions_not_listed") or s_.get("files_not_listed"):
                say("    not listed: %s %s" % (s_.get("revisions_not_listed"), s_.get("files_not_listed")))
                continue
            say("    newest revision: note %r; %s files %s, %s; names %s" % (s_.get("newest_note"), s_.get("files"), s_.get("files_by_kind"), mb(s_.get("files_bytes")), [(n, mb(b)) for n, b in (s_.get("file_names") or [])]))
            if s_.get("read_in_place"):
                say("    read in place: %s" % s_["read_in_place"])
        ytd = {s_["name"]: str(s_.get("newest"))[:10] for s_ in sets if re.search(r"YTD", s_["name"], re.I)}
        (r.ok if (bool(ytd) and all(day >= "2026-12-03" for day in ytd.values())) else r.warn)( "the year-to-date data sets are current (a revision in the last ten days): %s" % (ytd or "no data set named YTD"))
        r.section("3. The head of the newest files")
        for s_ in sets:
            for h in s_.get("heads") or []:
                say("%s / %s (%s, %s)" % (s_["name"][:40], h.get("file"), mb(h.get("bytes")), h.get("wrapped")))
                if h.get("not_read"):
                    say("    not read: %s" % h["not_read"])
                    continue
                say("    %s columns split by %r; names %s" % (h.get("columns"), h.get("split_by"), h.get("names") if h.get("names") else "none at its top - kinds of its first line: %s" % h.get("first_line_kinds")))
                if h.get("identifier_columns"):
                    say("    identifier columns (never read out): %s" % h["identifier_columns"])
                for row in h.get("rows") or []:
                    say("    a row: %s" % json.dumps(row)[:900])
                say("    dates at its start %s; at its end %s%s" % (h.get("dates_at_its_start"), h.get("dates_at_its_end"), "" if not h.get("end_not_read") else " (end not read: %s)" % h["end_not_read"]))
        r.kv(invocations_by_hand=1, entitled=len(sets), failed=len(fails), seconds=out.get("seconds"))
        if fails:
            sys.exit(1)


if __name__ == "__main__":
    main()
