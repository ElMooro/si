#!/usr/bin/env python3
"""ops 7174 - the door, proven in Lambda itself: ONE hand invoke of justhodl-ai-chat with the preflight a browser sends
before every chat message (method OPTIONS).  The engine's own handler answers it at once with HTTP 200 and an empty
body: no provider, no language model, no bucket is touched, nothing is written.

Why: the six doors were checked in their packages (ops 7172) and on the runner (ops 7171), but none of the six had run
by itself yet, and the chat is the one a visitor uses.  A door that could not load would show here as an import error.

ONE invoke - disclosed to Khalid.  Not to be re-run as a routine check (ops 7172 reads the logs instead).
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7174_ai_chat_door_preflight"
FN = "justhodl-ai-chat"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=90, retries={"max_attempts": 0}))
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1200])
            if not ok:
                fails.append(text)
            return ok

        now = datetime.now(timezone.utc)
        r.heading("7174 - the chat's door answers a browser's preflight, %s (ONE invoke)" % now.isoformat(timespec="seconds"))
        cfg = lam.get_function_configuration(FunctionName=FN)
        if not check(cfg.get("Handler") == "massive_door.lambda_handler" and cfg.get("LastUpdateStatus") == "Successful",
                     "before the invoke: handler %s, last update %s" % (cfg.get("Handler"), cfg.get("LastUpdateStatus"))):
            r.fail("not invoked")
            return 1
        event = {"requestContext": {"http": {"method": "OPTIONS"}}, "headers": {}}
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", LogType="Tail", Payload=json.dumps(event).encode())
        tail = base64.b64decode(resp.get("LogResult") or b"").decode("utf-8", "replace")
        try:
            out = json.loads(resp["Payload"].read() or b"null")
        except Exception:  # noqa: BLE001
            out = None
        report_line = next((ln for ln in tail.splitlines() if ln.startswith("REPORT")), "")
        took = re.search(r"Duration: ([\d.]+) ms", report_line)
        init = re.search(r"Init Duration: ([\d.]+) ms", report_line)
        mem = re.search(r"Max Memory Used: (\d+) MB", report_line)
        r.log("invoked at %s UTC: Lambda status %s, function error %s; %s ms%s, %s MB" % (
            now.strftime("%H:%M:%S"), resp.get("StatusCode"), resp.get("FunctionError"), took.group(1) if took else "?",
            " (cold start %s ms)" % init.group(1) if init else "", mem.group(1) if mem else "?"))
        check(resp.get("StatusCode") == 200 and not resp.get("FunctionError"), "the function started and returned: no import error, no handler-not-found")
        check(isinstance(out, dict) and out.get("statusCode") == 200 and out.get("body") == "" and "Access-Control-Allow-Methods" in (out.get("headers") or {}),
              "the engine's own handler answered the preflight: HTTP %s, an empty body, its own CORS headers" % (out.get("statusCode") if isinstance(out, dict) else None))
        check("massive-door" not in tail and "ImportModuleError" not in tail and "Traceback" not in tail,
              "the door made no complaint: the stand-in is in place in this function")
        (r.ok if not fails else r.fail)("clean" if not fails else "%d checks failed" % len(fails))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
