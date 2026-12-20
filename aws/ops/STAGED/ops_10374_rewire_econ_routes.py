"""ops 10374 - wire again the 15 ECONOMICS rows ops 10370 took back out (Eurostat and FRED routes answered empty
before symdir free_lanes 2.8.2 read observation answers).  Same rules and read-back as ops 10370, picks in
ops_10374_econ_picks.json.  Waits until justhodl-symdir was deployed after the 2.8.2 commit."""
import pathlib
import re
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def main():
    import boto3
    import importlib.util as iu
    lam = boto3.client("lambda", region_name="us-east-1")
    import io
    import urllib.request
    import zipfile
    for _ in range(40):                                            # wait for the deployed code to carry 2.8.2
        try:
            url = lam.get_function(FunctionName="justhodl-symdir")["Code"]["Location"]
            z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(url, timeout=120).read()))
            src = next((z.read(n) for n in z.namelist() if n.endswith("free_lanes.py")), b"")
            if re.search(rb'free-lanes\.v2\.(8\.[2-9]|9|1[0-9])', src):
                print("symdir runs free_lanes 2.8.2")
                break
        except Exception as ex:  # noqa: BLE001
            print("check failed: %r" % ex)
        time.sleep(60)
    s = iu.spec_from_file_location("w70", ROOT / "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
    m = iu.module_from_spec(s)
    s.loader.exec_module(m)
    sys.argv = [sys.argv[0], "--picks", "aws/ops/STAGED/ops_10374_econ_picks.json"]
    m.main()


if __name__ == "__main__":
    main()
