"""ops 10374 - wire again the 15 ECONOMICS rows ops 10370 took back out (Eurostat and FRED routes answered empty
before symdir free_lanes 2.8.2 read observation answers).  Same rules and read-back as ops 10370, picks in
ops_10374_econ_picks.json.  Waits until justhodl-symdir was deployed after the 2.8.2 commit."""
import pathlib
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def main():
    import boto3
    import importlib.util as iu
    lam = boto3.client("lambda", region_name="us-east-1")
    for _ in range(30):                                            # 2.8.2 pushed 15:33 UTC Dec 20
        if lam.get_function_configuration(FunctionName="justhodl-symdir").get("LastModified", "") >= "2026-12-20T15:34":
            break
        time.sleep(60)
    s = iu.spec_from_file_location("w70", ROOT / "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
    m = iu.module_from_spec(s)
    s.loader.exec_module(m)
    sys.argv = [sys.argv[0], "--picks", "aws/ops/STAGED/ops_10374_econ_picks.json"]
    m.main()


if __name__ == "__main__":
    main()
