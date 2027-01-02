"""Risk Gate authority boundary regressions, no external services."""
from pathlib import Path
import sys,unittest
ROOT=Path(__file__).resolve().parents[4]
sys.path[:0]=[str(ROOT/'aws/shared'),str(ROOT/'aws/shared/tests'),str(ROOT/'tests')]
class EarningsDates(unittest.TestCase):
    def test_dates_come_from_the_fmp_calendar_once_the_paid_one_expired(self):
        import io,json,types
        docs={'data/finviz-signals.json':{'signals':{'ath_volume':[{'ticker':'AAA','company':'A'}],'horizontal_strong':[{'ticker':'AAA'}],'golden_cross':[{'ticker':'AAA'}]}},
              'data/benzinga-earnings-calendar.json':{'status':'EXPIRED','upcoming':[{'ticker':'AAA','date':'2026-10-09'}]},
              'data/estimate-revisions.json':{'calendar_rows':[{'ticker':'AAA','date':'2099-02-03'},{'ticker':'AAA','date':'2099-01-02'},{'ticker':'BBB','date':None}]}}
        written={}
        class S3:
            def get_object(self,Bucket,Key):
                if Key not in docs:raise KeyError(Key)
                return {'Body':io.BytesIO(json.dumps(docs[Key]).encode())}
            def put_object(self,**k):written[k['Key']]=json.loads(k['Body'])
        saved=sys.modules.get('boto3');fake=types.ModuleType('boto3');fake.client=lambda *a,**k:S3();fake.resource=lambda *a,**k:None;sys.modules['boto3']=fake
        source=ROOT/'aws/lambdas/justhodl-best-setups/source';sys.path.insert(0,str(source))
        try:
            ns={'__name__':'bs','__file__':str(source/'lambda_function.py')};exec(compile((source/'lambda_function.py').read_text(),'bs','exec'),ns)
            ns['s3']=S3();ns['lambda_handler']({},None)
        finally:
            sys.path.remove(str(source))
            if saved is not None:sys.modules['boto3']=saved
            else:sys.modules.pop('boto3',None)
        row={r['ticker']:r for r in written['data/best-setups.json']['top_setups']}['AAA']
        self.assertEqual(row['earnings_date'],'2099-01-02')


if __name__=='__main__':
    from retail_consumer_test_support import Boundaries
    from sector_consumer_test_support import SectorBoundaries
    suite=unittest.TestLoader().discover(str(ROOT/'aws/shared/tests'),pattern='test_risk_gate_authority.py')
    suite.addTests(unittest.TestLoader().loadTestsFromName('test_capital_research_boundary.Tests.test_best_setups_full_handler_legacy_scores_cannot_add_names_or_signals'))
    suite.addTests(unittest.TestLoader().loadTestsFromName('test_capital_research_boundary.Tests.test_best_setups_rejects_legacy_flow_hidden_behind_new_envelope'))
    suite.addTests(unittest.TestLoader().loadTestsFromName('test_fabric_numeric.Whole.test_real_producer_to_real_best_setups_cannot_change_rank_or_seed_names'))
    suite.addTests(unittest.defaultTestLoader.loadTestsFromTestCase(Boundaries))
    suite.addTests(unittest.defaultTestLoader.loadTestsFromTestCase(SectorBoundaries))
    suite.addTests(unittest.defaultTestLoader.loadTestsFromTestCase(EarningsDates))
    result=unittest.TextTestRunner(verbosity=2).run(suite)
    sys.exit(0 if result.wasSuccessful() else 1)
