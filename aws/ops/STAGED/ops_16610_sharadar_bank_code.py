"""ops 16610 (Sharadar page): the daily Sharadar update's new code (2.1.0, which also counts what is held) goes in place ahead of the
deploy lane, so the page's counts refresh with the next morning's run. Starts nothing."""
import io
import pathlib
import sys
import zipfile

ROOT = pathlib.Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))


def main():
    import urllib.request
    import boto3
    import _lambda_deploy_helpers as H
    from ops_report import report
    name = "justhodl-sharadar-bank"
    with report("ops_16610_sharadar_bank_code") as r:
        lam = boto3.client("lambda", region_name="us-east-1")
        z = H.build_zip(ROOT / "aws/lambdas" / name / "source")
        lam.update_function_code(FunctionName=name, ZipFile=z)
        lam.get_waiter("function_updated_v2").wait(FunctionName=name)
        f = lam.get_function(FunctionName=name)
        live = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(f["Code"]["Location"], timeout=60).read()))
        good = b'VERSION = "2.1.0"' in live.read("lambda_function.py") and "sharadar_cover.py" in live.namelist() and f["Configuration"]["LastUpdateStatus"] == "Successful"
        (r.ok if good else r.fail)("%s runs 2.1.0 with the counting module: %s" % (name, good))
        if not good:
            sys.exit(1)


main()
