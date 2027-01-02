from pathlib import Path
import ast,sys,unittest
ROOT=Path(__file__).resolve().parents[4]
sys.path[:0]=[str(ROOT/'tests'),str(ROOT/'aws/shared')]
SRC=(Path(__file__).resolve().parents[1]/'source/lambda_function.py').read_text(encoding='utf-8')

def functions(*names):
    scope={}
    exec(compile(ast.Module([n for n in ast.parse(SRC).body if getattr(n,'name','') in names],[]),'src','exec'),scope)
    return scope

class FeedReaders(unittest.TestCase):
    def test_readers_match_the_feeds_as_they_are_published_now(self):
        f=functions('extract_insider','extract_radar','extract_activist','zero_rows_reason')
        self.assertEqual(f['extract_insider']({'top_setups':[{'ticker':'MTDR','n_insiders':8,'total_value_usd':1596722.45}]})['MTDR']['value'],1596722.45)
        self.assertEqual(f['extract_radar']({'accumulating':{'stocks':[{'ticker':'EIX','bottom_score':71.0}],'etfs':[{'ticker':'SOXX','bottom_score':100.0}],'countries':[]}}),{'EIX':71.0})
        self.assertEqual(f['extract_activist']({'all_setups':[{'target_ticker':'CSV','pct_owned':7.3},{'target_ticker':None,'pct_owned':9}]}),{'CSV':7.3})
        self.assertTrue(f['zero_rows_reason']({'calls_eligible':False}).startswith('withheld_upstream'))
        self.assertEqual(f['zero_rows_reason']({}),'read_ok_but_zero_rows')
    def test_too_little_evidence_ranks_nobody(self):
        self.assertIn('for tk in (tickers if state == "OK" else ())',SRC)

if __name__=='__main__':
    loader=unittest.defaultTestLoader
    suite=loader.discover(str(ROOT/'tests'),pattern='test_offexchange_consumers.py')
    suite.addTests(loader.loadTestsFromTestCase(FeedReaders))
    sys.exit(0 if unittest.TextTestRunner(verbosity=2).run(suite).wasSuccessful() else 1)
