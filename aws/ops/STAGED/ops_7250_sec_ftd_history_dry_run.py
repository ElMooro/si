#!/usr/bin/env python3
"""ops 7250 - read only, re-runnable: dry run of the SEC fails archive's bank (justhodl-sec-ftd-history) on the real SEC.

The engine's own code, loaded from this checkout, against the real bucket (any write stops the run) and the real
sec.gov, slowly:
  A. its run() in dry mode on the first six archives of the record (2004 into 2005), in order;
  B. six archives of other eras read and counted one by one (the quarter of 16 September 2008, the last quarterly
     one, the first half-month one, the two re-issued ones, the newest);
  C. whether the engine's role may write where the bank keeps its files;
  D. what the older folder data/warm/sec-ftd/ holds (for the record; the bank does not read it).
About fourteen requests to the SEC. No identifier of a security is printed.
"""
from pathlib import Path
import importlib.util
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-sec-ftd-history" / "source"))
NAME = "ops_7250_sec_ftd_history_dry_run"
BUCKET = "justhodl-dashboard-live"
ROLE = "arn:aws:iam::857687956942:role/lambda-execution-role"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|auth=|key=|secret=|password=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"),
         (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b[A-Za-z0-9_\-]{40,}\b"), "<long token>"),
         (re.compile(r"\b\d{12}\b"), "<account>")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text.replace("\n", " ").strip()


def load(name):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(name + "_*.py"))
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def middle(values):
    v = sorted(x for x in values if x is not None)
    return v[len(v) // 2] if v else None


def main():
    import boto3
    from ops_report import report
    import ftd_archive as A
    import lambda_function as L
    s3 = boto3.client("s3", region_name="us-east-1")
    ro = load("ops_7224").ReadOnly(s3)
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:900])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7250 - dry run of the SEC fails archive's bank (read only)")
        ask = L.client()

        r.section("A. the engine's own run, dry, on the record's first six archives")
        t0 = time.time()
        try:
            out = L.run(ro, ask, time.time() + 300, dry=True, log=lambda m: r.log("    " + clean(m)[:300]), limit=6)
            r.log("returned in %.0f s: %s" % (time.time() - t0, clean(json.dumps(out))[:700]))
            check(out.get("ok") and out.get("dry_run") and out.get("written") == [] and out.get("banked_now") in (0, 6),
                  "the dry run went through and wrote nothing (%s archives advertised, %s held before, first date %s)" % (out.get("advertised"), out.get("held") - out.get("banked_now"), out.get("first")))
            check(out.get("first") in (None, A.FIRST_DATE), "the record starts on %s" % out.get("first"))
            r.log("half months the SEC's page does not list: %s" % out.get("missing_half_months"))
        except Exception as e:  # noqa: BLE001
            check(False, "the dry run stopped: %s: %s" % (type(e).__name__, clean(e)[:300]))

        listing = A.advertised(ask(A.INDEX).decode("utf-8", "replace"))
        if fails:
            r.section("A2. the lines the reader would not take as rows, in the record's first eight archives")
            import io
            import zipfile
            for item in listing[:8]:
                time.sleep(0.8)
                raw = ask(item["url"])
                with zipfile.ZipFile(io.BytesIO(raw)) as z:
                    for m in z.infolist():
                        body = z.read(m)
                        try:
                            text = body.decode("utf-8-sig")
                        except UnicodeDecodeError:
                            text = body.decode("latin-1")
                        kinds, shown, rows = {}, [], 0
                        for line in text.splitlines()[1:]:
                            if not line.strip():
                                continue
                            f = line.split("|")
                            why = None
                            if len(f) != 6:
                                why = "%d fields" % len(f)
                            elif not re.fullmatch(r"[0-9]{8}", f[0].strip()):
                                why = "date %r" % f[0].strip()[:12]
                            elif not f[3].strip().isdigit():
                                why = "quantity %r" % f[3].strip()[:14]
                            elif not f[1].strip():
                                why = "no identifier"
                            if why is None:
                                rows += 1
                                continue
                            if line.strip().startswith("Trailer"):
                                kinds["control line"] = kinds.get("control line", 0) + 1
                                continue
                            kind = re.sub(r"[0-9]+", "N", why)
                            kinds[kind] = kinds.get(kind, 0) + 1
                            if len(shown) < 3:
                                g = list(f)
                                if len(g) > 1:
                                    g[1] = "#" * len(g[1])
                                shown.append(clean("|".join(g))[:150])
                        r.log("%s / %s: %s rows; not rows: %s %s" % (item["name"], m.filename, format(rows, ","), kinds, shown))

        r.section("B. six archives of other eras, one by one")
        by_name = {x["name"]: x for x in listing}
        picks = ["cnsp_sec_fails_2008q3.zip", "cnsp_sec_fails_2009q2.zip", "cnsfails200907a.zip"] + [x["name"] for x in listing if x["issue"] >= 0] + [listing[-1]["name"]]
        for name in picks:
            item = by_name.get(name)
            if item is None:
                check(False, "%s is not advertised" % name)
                continue
            time.sleep(1.0)
            try:
                raw = ask(item["url"])
                t0 = time.time()
                members, by_date = A.read_archive(raw)
                dates, cols, carry = A.summarise(by_date, None, before=1000)
                took = time.time() - t0
                at = dates.index(A.ALL_FROM) if A.ALL_FROM in dates else None
                r.log("%s: %s B; members %s; %d dates %s .. %s; read and counted in %.1f s" % (
                    name, format(len(raw), ","), [(m["name"], m["control"], m["encoding"], m["repeated"], m["zero_balances"], m["odd_lines"]) for m in members], len(dates), dates[0], dates[-1], took))
                r.log("    a middle date: all %s, of 10,000 or more %s, of 100,000 %s, of a million %s; shares %s; dollars %s (priced %s, set aside %s); still failing on the last date: %d securities" % (
                    middle(cols["n"]), middle(cols["n10k"]), middle(cols["n100k"]), middle(cols["n1m"]), format(middle(cols["sh"]), ","),
                    format(middle(cols["usd"]) or 0, ","), middle(cols["priced"]), max(cols["aside"]), len(carry)))
                if at is not None:
                    r.log("    around %s, all listed: %s -> %s; of 10,000 or more: %s -> %s" % (A.ALL_FROM, cols["n"][at - 1], cols["n"][at], cols["n10k"][at - 1], cols["n10k"][at]))
                    check(cols["n"][at - 1] == cols["n10k"][at - 1] and cols["n"][at] > cols["n10k"][at], "the day before %s only balances of 10,000 or more are listed, from it every balance" % A.ALL_FROM)
                check(len(dates) >= 5 and all(n >= k for n, k in zip(cols["n"], cols["n10k"])), "%s reads whole" % name)
            except Exception as e:  # noqa: BLE001
                check(False, "%s did not read: %s: %s" % (name, type(e).__name__, clean(e)[:240]))

        r.section("C. may the engine's role write where the bank keeps its files")
        try:
            iam = boto3.client("iam")
            keys = ["sec-ftd/original/cnsfails202611a.zip", "sec-ftd/summary/x.sum.gz", "sec-ftd/state/x.carry.gz", "data/warm/sec-ftd-history/joined.json.gz", "data/warm/sec-ftd-history/_state.json"]
            res = iam.simulate_principal_policy(PolicySourceArn=ROLE, ActionNames=["s3:PutObject", "s3:GetObject"], ResourceArns=["arn:aws:s3:::%s/%s" % (BUCKET, k) for k in keys])
            verdicts = {}
            for x in res.get("EvaluationResults") or []:
                verdicts.setdefault(x["EvalDecision"], []).append("%s %s" % (x["EvalActionName"], x["EvalResourceName"].split(":::")[-1].split("/", 1)[-1]))
            r.log("simulation: %s" % {k: len(v) for k, v in verdicts.items()})
            check(set(verdicts) == {"allowed"}, "the role may read and write all five places" if set(verdicts) == {"allowed"} else "not allowed: %s" % [v for k, v in verdicts.items() if k != "allowed"])
            res = iam.simulate_principal_policy(PolicySourceArn=ROLE, ActionNames=["s3:ListBucket"], ResourceArns=["arn:aws:s3:::%s" % BUCKET])
            r.log("list the bucket (a missing file then answers 'no such key', not 'denied'): %s" % [x["EvalDecision"] for x in res.get("EvaluationResults") or []])
        except Exception as e:  # noqa: BLE001
            r.warn("the role could not be simulated: %s" % type(e).__name__)

        r.section("D. the older folder data/warm/sec-ftd/ (not read by the bank)")
        try:
            names, sizes = [], 0
            for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="data/warm/sec-ftd/"):
                for o in pg.get("Contents") or []:
                    names.append((o["Key"][len("data/warm/sec-ftd/"):], o["Size"], str(o["LastModified"])[:10]))
                    sizes += o["Size"]
            names.sort()
            r.log("%d objects, %s B; first %s; last %s" % (len(names), format(sizes, ","), names[:2], names[-2:]))
        except Exception as e:  # noqa: BLE001
            r.log("not listed: %s" % type(e).__name__)
        r.kv(failures=len(fails))


if __name__ == "__main__":
    main()
