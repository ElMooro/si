"""Production consumer qualification checks with offline source fixtures."""
from pathlib import Path
import sys, unittest
ROOT=Path(__file__).resolve().parents[4]
sys.path[:0]=[str(ROOT/'aws/shared'),str(ROOT/'aws/shared/tests'),str(ROOT/'tests')]
class PeadSource(unittest.TestCase):
    def test_pead_family_reads_the_detector_when_the_tracker_has_no_forecast_surprise(self):
        import types,json
        saved=sys.modules.get('boto3');written={}
        docs={'data/earnings-tracker.json':{'generated_at':'2026-12-23','pead_signals':[{'ticker':'AVGO','eps_yoy_pct':19.6,'pead_score':80}]},
              'data/pead-signals.json':{'generated_at':'2026-12-23','summary':{'top_30_overall':[{'symbol':'MRNA','score':96.0}]}},
              'data/resilience.json':{'generated_at':'2026-12-23','all_resilient':[{'ticker':'MRNA','resilience':70}]}}
        class S3:
            def get_object(self,Bucket,Key):
                import io
                if Key not in docs:raise KeyError(Key)
                return {'Body':io.BytesIO(json.dumps(docs[Key]).encode())}
            def put_object(self,**k):written[k['Key']]=json.loads(k['Body'])
        fake=types.ModuleType('boto3');fake.client=lambda *a,**k:S3();sys.modules['boto3']=fake
        try:
            ns={'__name__':'ec'};exec(compile((ROOT/'aws/lambdas/justhodl-equity-confluence/source/lambda_function.py').read_text(),'ec','exec'),ns)
            ns['s3']=S3();ns['lambda_handler']({},None)
        finally:
            if saved is not None:sys.modules['boto3']=saved
            else:sys.modules.pop('boto3',None)
        out=written['data/equity-confluence.json'];book={b['ticker']:b for b in out['confluence_book']}
        self.assertEqual(sorted(book['MRNA']['families']),['absorption','pead']);self.assertNotIn('AVGO',out['xray_map'])
        self.assertIn('pead-signals: 1 bullish',out['diagnostics']);self.assertEqual(ns['_rows']({'summary':None},'summary.x'),[])


if __name__=='__main__':
    suite=unittest.TestSuite()
    suite.addTests(unittest.TestLoader().loadTestsFromName('test_capital_research_boundary.Tests.test_equity_no_direct_capital_family_or_scorecard_auto_promotion'))
    suite.addTests(unittest.defaultTestLoader.loadTestsFromName('etf_holdings_test_support.NativeHandlers'))
    suite.addTests(unittest.defaultTestLoader.loadTestsFromTestCase(PeadSource))
    result=unittest.TextTestRunner(verbosity=2).run(suite)
    sys.exit(0 if result.wasSuccessful() else 1)
