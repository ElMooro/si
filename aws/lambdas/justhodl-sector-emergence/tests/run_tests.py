"""Provider-flow decision boundary regression; no AWS calls."""
from pathlib import Path
import sys,unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[4]/"tests"))
from provider_flow_test_support import FlowBoundaries
import json,types
from unittest.mock import patch
SRC=(Path(__file__).resolve().parents[1]/"source/lambda_function.py").read_text(encoding="utf-8")


class MissingPrices(unittest.TestCase):
    def run_engine(self,absent):
        wrote=[]
        s3=types.SimpleNamespace(put_object=lambda **k:wrote.append(json.loads(k["Body"])),get_object=lambda **k:(_ for _ in ()).throw(KeyError(k["Key"])))
        fake={"boto3":types.SimpleNamespace(client=lambda *a,**k:s3),"managed_secret":types.SimpleNamespace(managed_secret=lambda *a,**k:"x"),"polygon_bankfirst":types.SimpleNamespace(install=lambda:None)}
        ns={"__name__":"se"}
        with patch.dict(sys.modules,fake):exec(compile(SRC,"se","exec"),ns)
        ns["fetch"]=lambda t:(t,[] if t in absent else [100+i*0.1 for i in range(290)])
        ns["lambda_handler"]();return wrote[0]
    def test_a_sector_without_prices_is_named_and_breadth_is_never_filled_in(self):
        d=self.run_engine({"XLK","JPM","V","MA"})
        self.assertEqual(set(d["sectors_missing"]),{"XLK","XLF"});self.assertEqual(len(d["sectors"]),9)
        self.assertIn("3 of 6 members",d["sectors_missing"]["XLF"]);self.assertEqual({r["n_members_read"] for r in d["sectors"]},{6})
        self.assertEqual(self.run_engine(set())["sectors_missing"],{})
if __name__ == "__main__":
    result=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(FlowBoundaries))
    more=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(MissingPrices))
    if not more.wasSuccessful():raise SystemExit(1)
    if not result.wasSuccessful():raise SystemExit(1)
