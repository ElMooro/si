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
    def test_radar_rows_are_read_as_published_now(self):
        f=functions('extract_radar_dist')['extract_radar_dist']
        self.assertEqual(f({'distributing':{'stocks':[{'ticker':'NET','top_score':100.0}],'etfs':[{'ticker':'XLV','top_score':42.8}],'countries':[]}}),{'NET':100.0})
        self.assertEqual(f({'distributing':[{'ticker':'A','score':3}]}),{'A':3.0})
    def test_state_is_ok_only_when_a_name_could_pass(self):
        lines=SRC.splitlines();i=next(k for k,x in enumerate(lines) if x.startswith('    live = ['))
        block='\n'.join(x[4:] for x in lines[i:i+3])
        for norm,want in (({'insider_sell_cluster':{'A':1}},'INSUFFICIENT_DATA'),({'insider_sell_cluster':{'A':1},'radar_distributing':{'B':1}},'OK'),
                          ({'dark_distribution':{'A':1},'radar_distributing':{'A':1}},'INSUFFICIENT_DATA'),({},'INSUFFICIENT_DATA')):
            s={'norm':norm,'eff_w':{'insider_sell_cluster':0.35,'svr_high':0.25,'dark_distribution':0.2,'radar_distributing':0.2},'MIN_WEIGHT':0.40,
               'TIER':{'insider_sell_cluster':'tier_1','svr_high':'tier_1','dark_distribution':'tier_3','radar_distributing':'tier_4'}}
            exec(block,s);self.assertEqual(s['state'],want)

if __name__=='__main__':
    loader=unittest.defaultTestLoader
    suite=loader.discover(str(ROOT/'tests'),pattern='test_offexchange_consumers.py')
    suite.addTests(loader.loadTestsFromTestCase(FeedReaders))
    sys.exit(0 if unittest.TextTestRunner(verbosity=2).run(suite).wasSuccessful() else 1)
