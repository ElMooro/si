#!/usr/bin/env python3
"""ops 7144 - APPLY: write the SSM parameter /justhodl/massive/mode = "auto" (a plain String, not a secret).
The chart's proxy reads it at its NEXT deploy only (deploy-workers.yml puts it as the Worker's MASSIVE_MODE): with "auto"
(or no parameter) the Worker asks Massive first and FMP only on a refusal.  This is the normal state; it undoes ops 7143
after a deploy.  Nothing else is touched; no function is invoked."""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7144_chart_proxy_mode_auto"
VALUE = "auto"


def main():
    import boto3
    from ops_report import report
    ssm = boto3.client("ssm", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("7144 - the chart's proxy mode parameter -> %r (APPLY)" % VALUE)
        try:
            before = ssm.get_parameter(Name="/justhodl/massive/mode")["Parameter"]["Value"]
        except Exception as e:                               # noqa: BLE001
            before = "(none: %s)" % type(e).__name__
        ssm.put_parameter(Name="/justhodl/massive/mode", Value=VALUE, Type="String", Overwrite=True,
                          Description="auto | off - read by deploy-workers.yml for the data proxy's MASSIVE_MODE (src/massive-standin.js)")
        after = ssm.get_parameter(Name="/justhodl/massive/mode")["Parameter"]["Value"]
        r.log("before: %s; now: %s" % (before, after))
        r.kv(before=before, now=after)
        if after != VALUE:
            r.fail("the parameter does not hold %r" % VALUE)
            raise SystemExit(1)
        r.ok("written; the Worker takes it at its next deploy")


if __name__ == "__main__":
    main()
