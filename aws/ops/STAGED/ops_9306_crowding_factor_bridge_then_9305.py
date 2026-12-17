#!/usr/bin/env python3
"""ops 9306 - puts justhodl-crowding-board 1.0.1 and justhodl-factor-model 1.0.1 in place without waiting for the
shared Deploy Lambdas line (30 runs deep on 2026-12-17), then runs ops 9305 (Khalid, 2026-12-17 05:06 UTC,
"I like these build all of them", items 1 and 6).

Only lambda_function.py changed in either engine (commits 5994ccf2, c6a725de), so this takes each function's
live package, keeps a private copy, swaps that one file for the committed one and uploads it. Everything else in the
package (shared modules, settings, schedule) stays as the deploy built it; the queued deploy later writes the same
code. No signed link, key or CUSIP is printed. Undo: upload the private copy back.
"""
from datetime import datetime, timezone
from pathlib import Path
import importlib.util
import io
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

NAME = "ops_9306_crowding_factor_bridge_then_9305"
PRIV = "justhodl-ops-private-857687956942"
FNS = ("justhodl-crowding-board", "justhodl-factor-model")


def main():
    import boto3
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    ok_all = True
    with report(NAME) as r:
        r.section("1. swap lambda_function.py in the live packages")
        for fn in FNS:
            new_src = (ROOT / "aws" / "lambdas" / fn / "source" / "lambda_function.py").read_bytes()
            want = [ln for ln in new_src.decode().splitlines() if ln.startswith("VERSION")]
            f = lam.get_function(FunctionName=fn)
            with urllib.request.urlopen(f["Code"]["Location"], timeout=120) as resp:   # signed link: never logged
                old = resp.read()
            s3.put_object(Bucket=PRIV, Key="backups/%s-%s.zip" % (fn, stamp), Body=old)
            zin = zipfile.ZipFile(io.BytesIO(old))
            names = zin.namelist()
            if "lambda_function.py" not in names:
                r.warn("%s: package has no top-level lambda_function.py (%d files); left alone" % (fn, len(names)))
                ok_all = False
                continue
            buf = io.BytesIO()
            with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zout:
                for info in zin.infolist():
                    data = new_src if info.filename == "lambda_function.py" else zin.read(info.filename)
                    zi = zipfile.ZipInfo(info.filename, date_time=info.date_time)
                    zi.external_attr = info.external_attr
                    zi.compress_type = zipfile.ZIP_DEFLATED
                    zout.writestr(zi, data)
            lam.update_function_code(FunctionName=fn, ZipFile=buf.getvalue())
            for _ in range(40):
                time.sleep(6)
                c = lam.get_function_configuration(FunctionName=fn)
                if c.get("LastUpdateStatus") == "Successful":
                    break
            r.log("%s: %d files kept, new %s, backup kept privately, update %s" % (
                fn, len(names), want[0] if want else "?", c.get("LastUpdateStatus")))
            ok_all = ok_all and c.get("LastUpdateStatus") == "Successful"
        if not ok_all:
            r.warn("not every package updated; 9305 not started")
            return
        r.ok("both packages carry the committed lambda_function.py")

    spec = importlib.util.spec_from_file_location("ops9305", str(ROOT / "aws" / "ops" / "STAGED" /
                                                                "ops_9305_crowding_board_dated_windows.py"))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    m.main()


if __name__ == "__main__":
    main()
