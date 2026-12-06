#!/usr/bin/env python3
"""ops 7276 - re-runnable, changes nothing: the own tests of every engine that carries the Massive stand-in, run HERE,
on the runner, exactly as the deploy gate runs them (python3 <engine>/tests/run_tests.py, or pytest for the few without).

Why: the fleet deploy of 2026-12-06 22:47 UTC stopped at the gate on one test of the daily report. Its collector reads
the fleet's switch; on this runner there are credentials, the live switch says "first", and the real warehouse answered
a real ticker before the test's fixture provider was asked. In the sandbox (no credentials) the same test passes. The
gate stops at the first failing engine, so each further test of that kind would cost a deploy attempt. This op runs
all of them at once under the runner's own conditions and names every engine whose tests fail here.

Nothing is written to the bucket by this op itself; no function is invoked; no provider is asked by this op. A test
suite is the same code the gate runs before every deploy.
Private engines (sizing, tickets, the portfolio snapshot, factor risk): only the exit code and the failing tests' names.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
import os
import re
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7276_importers_tests_on_the_runner"
PRIVATE = {"justhodl-position-sizer", "justhodl-ticket-ai-rationale", "justhodl-risk-sizer", "justhodl-portfolio-sizer", "justhodl-trade-tickets",
           "justhodl-trade-ticket-monitor", "justhodl-portfolio-snapshot", "justhodl-factor-risk", "justhodl-portfolio-risk", "justhodl-sizing-engine",
           "justhodl-trade-journal", "justhodl-trade-logger", "justhodl-paper-book"}
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b[A-Za-z0-9_\-]{40,}\b"), "<long token>"), (re.compile(r"\b\d{12}\b"), "[account]"), (re.compile(r"AKIA[0-9A-Z]{12,}"), "[key id]")]


def clean(text):
    text = str(text)
    for rx, to in _MASK:
        text = rx.sub(to, text)
    return text.replace("\n", " ")


def main():
    from ops_report import report
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        say = lambda t: r.log(clean(t)[:1500])      # noqa: E731
        r.heading("ops 7276 - the importers' own tests on the runner, %s UTC" % now.strftime("%Y-%m-%d %H:%M"))
        subprocess.run([sys.executable, "-m", "pip", "install", "-q", "boto3", "pytest", "jsonschema", "numpy==2.3.5"], cwd=ROOT, capture_output=True, timeout=400)
        got = subprocess.run([sys.executable, "scripts/shared_dependents.py", "aws/shared/massive_standin.py"], cwd=ROOT, capture_output=True, text=True, timeout=300)
        deps = [x for x in got.stdout.split() if x.strip()]
        say("%d engines carry the stand-in (scripts/shared_dependents.py); python %s" % (len(deps), sys.version.split()[0]))
        env = dict(os.environ)

        def one(fn):
            d = ROOT / "aws" / "lambdas" / fn
            started = time.time()
            if (d / "tests" / "run_tests.py").is_file():
                cmd, how, extra = [sys.executable, str(d / "tests" / "run_tests.py")], "run_tests.py", {}
            elif list((d / "tests").glob("test_*.py")) if (d / "tests").is_dir() else []:
                cmd, how = [sys.executable, "-m", "pytest", "-q", str(d / "tests"), "-x"], "pytest"
                extra = {"PYTHONPATH": "aws/shared:%s/source:%s/tests" % (d, d)}
            else:
                return fn, "no tests", None, "", 0.0
            try:
                p = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=420, env=dict(env, **extra))
                return fn, how, p.returncode, (p.stdout or "") + "\n" + (p.stderr or ""), time.time() - started
            except subprocess.TimeoutExpired:
                return fn, how, "timeout", "", time.time() - started
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(one, deps))
        failed = [x for x in results if x[2] not in (0, None)]
        say("ran: %d with tests, %d without; passed %d; FAILED %d; slowest %s" % (
            sum(1 for x in results if x[2] is not None), sum(1 for x in results if x[2] is None), sum(1 for x in results if x[2] == 0), len(failed),
            ["%s %.0f s" % (x[0].replace("justhodl-", ""), x[4]) for x in sorted(results, key=lambda x: -x[4])[:4]]))
        for fn, how, rc, out, secs in failed:
            r.section(fn)
            names = sorted(set(re.findall(r"^(?:FAIL|ERROR): (\S+)", out, re.M)) | set(re.findall(r"^FAIL(?:ED)?\s+(\S+)", out, re.M)))
            say("%s: %s ended %s after %.0f s; failing tests named: %s" % (fn, how, rc, secs, names[:12] or "none named"))
            if fn in PRIVATE:
                continue
            lines = [x for x in out.strip().split("\n") if x.strip()]
            keep = [x for x in lines if re.search(r"Error|assert|FAIL|Traceback|!=|expected", x)][-10:]
            for x in (keep or lines[-8:]):
                say("    " + x.strip()[:300])
        r.kv(importers=len(deps), failed=len(failed))
        (r.ok if not failed else r.fail)("every importer's own tests pass on the runner" if not failed else "engines whose own tests fail on the runner: %s" % [x[0] for x in failed])
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
