#!/usr/bin/env python3
"""ops 7342 - APPLY (safe to run again): the statements switch, everyone - every engine reads statements from the own bank first

Khalid, 2026-12-07 12:56 CT: "Everything should read the new bank. We are moving away from all paid sources so we
should rely on our bank and data.html to feed all engines."

The switch is one small file, data/warm/fundamentals-history/_door.json, read by aws/shared/sec_statements through
aws/shared/fmp_bank: {"statements": "first" | "off", "only": [engines] | absent, "except": [engines]}.  With "first",
an engine's requests for a company's income statement, balance sheet and cash flow statement are answered from the
system's own bank of SEC filings when the bank has run within two days and holds the company in full; everything else
(a foreign filer, a fund, ratios, estimates, prices) goes on to the paid bank exactly as before.  No file, or "off",
changes nothing.  No engine is deployed, run or edited by this op; the previous switch file is backed up privately.

Run ONCE, only after ops 7341 has read stage 1's own runs clean: the file says "first" for every engine but one.  Each
of the 230 engines that carry the bank reader takes it up at its next run.  The earnings tracker is left on the paid
source: it lives on the newest quarter the day it is announced, and a filing reaches the SEC days after the announcement.

Ways back (run only to undo): ops 7340 (off); ops 7339 (stage 1 only).  No key is read; a signed code address is used and never logged.
"""
from datetime import datetime, timezone
from pathlib import Path
import io
import json
import re
import sys
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7342_statements_switch_everyone"
ACCOUNT = "857687956942"
BUCKET, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-%s" % ACCOUNT
SWITCH = "data/warm/fundamentals-history/_door.json"
HEARTBEAT = "data/warm/fundamentals-history/_heartbeat.json"
WANT = {'statements': 'first', 'except': ['justhodl-earnings-tracker']}
SAMPLE = ['justhodl-backlog', 'justhodl-gap-metrics', 'justhodl-coffee-can', 'justhodl-gf-value', 'justhodl-investor-lenses', 'justhodl-deal-scanner']


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"https?://[\w.-]*workers\.dev[^\s\"']*", "<edge>", text)
    text = re.sub(r"\b\d{12}\b", "<account>", text)
    return re.sub(r"\b[A-Za-z0-9_\-]{48,}\b", "<long token>", text).replace("\n", " ")


def main():
    import boto3
    from ops_report import report
    import sec_statements as S
    import fmp_bank
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1400])
            if not ok:
                fails.append(text)
            return ok

        def raw(key):
            try:
                return s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            except Exception:  # noqa: BLE001
                return None

        r.heading("ops 7342 - the statements switch, everyone - every engine reads statements from the own bank first")
        r.section("A. before")
        check(SWITCH == S.SWITCH and HEARTBEAT == S.HEARTBEAT, "the switch and the heartbeat are where the shared reader looks for them")
        before = raw(SWITCH)
        r.log("the switch file as it is: %s" % (clean(before.decode("utf-8", "replace"))[:400] if before else "absent (off)"))
        now = datetime.now(timezone.utc)
        if WANT.get("statements") == "first":
            beat = json.loads(raw(HEARTBEAT) or b"{}")
            try:
                age = (now - datetime.fromisoformat(str(beat.get("generated_at")).replace("Z", "+00:00"))).total_seconds() / 3600
            except ValueError:
                age = None
            held = beat.get("tickers") or []
            check(age is not None and age < 36 and (beat.get("statements") or {}).get("schema") == S.SCHEMA and len(held) >= 3000,
                  "the own bank is alive and keeps statements: made %s (%s hours ago), version %s, statements %s, %s companies held in full" % (
                      beat.get("generated_at"), None if age is None else round(age, 1), beat.get("version"), beat.get("statements"), format(len(held), ",")))
            import gzip
            for sym in ("AAPL", "MSFT", "JPM"):
                body = raw(S.COMPANY % sym)
                doc = json.loads(gzip.decompress(body) if body and body[:2] == b"\x1f\x8b" else (body or b"{}"))
                got = {p: len(S.rows_from(doc, p, "annual") or []) for p in S.PATHS}
                check(all(got.values()), "%s's document carries the three statements as the reader reads them: %s yearly rows" % (sym, got))
            for fn in SAMPLE:
                try:
                    info = lam.get_function(FunctionName=fn)
                    with urllib.request.urlopen(info["Code"]["Location"], timeout=90) as resp:          # signed address: never logged
                        z = zipfile.ZipFile(io.BytesIO(resp.read()))
                    names = set(z.namelist())
                    reader = z.read("fmp_bank.py").decode("utf-8", "replace") if "fmp_bank.py" in names else ""
                    same = "sec_statements.py" in names and z.read("sec_statements.py") == (ROOT / "aws/shared/sec_statements.py").read_bytes()
                    check(same and "def own_statements" in reader and "OWN_NEVER_IN" in reader,
                          "%s (code of %s) carries the repository's sec_statements.py and the bank reader that asks it first" % (fn, str(info["Configuration"].get("LastModified"))[:19]))
                except Exception as e:  # noqa: BLE001
                    check(False, "%s could not be read: %s" % (fn, type(e).__name__))
            check(not (set(WANT.get("only") or []) & fmp_bank.OWN_NEVER_IN), "no bank is named in the switch (the reader refuses inside the banks whatever the file says)")
        if fails:
            r.fail("the switch was not written")
            r.kv(status="RED", failures=len(fails))
            raise SystemExit(1)

        r.section("B. the switch")
        doc = dict(WANT, set_at=now.strftime("%Y-%m-%dT%H:%M:%SZ"), set_by=NAME,
                   note="statements = income-statement, balance-sheet-statement, cash-flow-statement. first = the system's own bank of SEC filings answers before the paid bank; off or no file = the paid bank as before.")
        same_meaning = False
        if before:
            try:
                was = json.loads(before)
                same_meaning = all(was.get(k) == doc.get(k) for k in ("statements", "only", "except"))
            except ValueError:
                pass
        if same_meaning:
            r.log("the switch already says this: left as it is")
        else:
            stamp = now.strftime("%Y%m%dT%H%M%SZ")
            if before:
                s3.put_object(Bucket=PRIVATE, Key="backups/statements-door/%s/_door.before.json" % stamp, Body=before, ContentType="application/json")
                r.log("the previous switch file is backed up privately under backups/statements-door/%s/" % stamp)
            s3.put_object(Bucket=BUCKET, Key=SWITCH, Body=json.dumps(doc, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
        after = json.loads(raw(SWITCH) or b"{}")
        check(all(after.get(k) == WANT.get(k) for k in ("statements", "only", "except")), "the switch file now reads: %s" % clean(json.dumps({k: after.get(k) for k in ("statements", "only", "except", "set_at", "set_by")}))[:900])
        S.forget()
        reader = lambda key: raw(key)                                                      # noqa: E731
        for fn in (SAMPLE + ["justhodl-any-other-engine", "justhodl-bank-histories"]):
            S.forget()
            r.log("   %-34s -> %s%s" % (fn, S.mode(fn, reader), " (and the reader refuses inside a bank)" if fn in fmp_bank.OWN_NEVER_IN else ""))
        r.log("an engine picks the switch up within fifteen minutes of its next start (a running container re-reads it every 900 s)")

        r.section("Verdict")
        r.kv(status="GREEN" if not fails else "RED", failures=len(fails))
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
