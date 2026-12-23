from pathlib import Path
import sys,unittest
ROOT=Path(__file__).resolve().parents[4]
sys.path[:0]=[str(ROOT/'tests'),str(ROOT/'aws/shared')]
class Cards(unittest.TestCase):
    def setUp(self):
        import types
        saved=sys.modules.get('boto3');fake=types.ModuleType('boto3');fake.client=lambda *a,**k:None;sys.modules['boto3']=fake
        self.ns={'__name__':'xray'}
        try:exec(compile((ROOT/'aws/lambdas/justhodl-stock-xray/source/lambda_function.py').read_text(),'xray','exec'),self.ns)
        finally:
            if saved is not None:sys.modules['boto3']=saved
            else:sys.modules.pop('boto3',None)
    def test_place_in_the_years_range_is_true_and_stays_inside_it(self):
        f=self.ns['range_place']
        self.assertEqual(f(100,-50),33)      # price 100, low 50, high 200; the old arithmetic said 67
        self.assertEqual((f(-3,-40),f(80,2),f(0,-20),f(25,0)),(0,100,0,100));self.assertIsNone(f(None,-5));self.assertIsNone(f(0,0))
    def test_revision_direction_comes_from_the_recorded_comparisons(self):
        rec=lambda t,p:{'ticker':t,'observations':[{'source_index':0,'target_status':'past_target','target_period_end':'2025-12-31'},{'source_index':1,'target_status':'current_or_future_target','target_period_end':'2027-12-31'}],
                        'comparisons':[{'source_index':0,'eps_change_pct_positive_base':9},{'source_index':1,'eps_change_pct_positive_base':p}]}
        self.assertEqual(self.ns['revision_directions'](None,{'request_records':[rec('A',2.0),rec('B',-3),rec('C',0.1),rec('D',None)]}),{'A':{'direction':'UP'},'B':{'direction':'DOWN'}})


if __name__=='__main__':
    suite=unittest.defaultTestLoader.discover(str(ROOT/'tests'),pattern='test_offexchange_consumers.py')
    suite.addTests(unittest.defaultTestLoader.loadTestsFromTestCase(Cards))
    sys.exit(0 if unittest.TextTestRunner(verbosity=2).run(suite).wasSuccessful() else 1)
