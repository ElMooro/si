"""ops 10705 (watchlist task): wire the 33 ECONOMICS rows that free official publishers carry under the same measure (ops 10700,
10703 FRED; ops 10704 ECB and Eurostat; reviewed): central bank balance sheets (ECB ILM / BSI), currency in circulation,
euro area unemployed persons, saving rate, import prices, GDP annualised, Finnish and Dutch productivity, Finnish
employment, long-term unemployment, loan growth, industrial confidence, euro area household debt (BIS via FRED) and
Israel unemployed persons (OECD via FRED).  The ops 10370 writer backs the alias map up, writes, reads every row back
and drops rows that do not answer.  These routes read the publisher each time, so they stay current by themselves."""
import importlib.util as iu
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def main():
    spec = iu.spec_from_file_location("w70", ROOT / "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
    W = iu.module_from_spec(spec)
    spec.loader.exec_module(W)
    sys.argv = [sys.argv[0], "--picks", str(ROOT / "aws/ops/STAGED/ops_10705_gov_picks.json")]
    W.main()


if __name__ == "__main__":
    main()
