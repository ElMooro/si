"""Synthetic direct/indirect Momentum consumer boundaries; no native invocation."""
from pathlib import Path
import sys,unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[4]/'tests/ops'))
from test_momentum_price_consumers import Tests
class SerialBeaters(unittest.TestCase):
    def test_streaks_come_from_the_pead_detector(self):
        import io,json,types
        root=Path(__file__).resolve().parents[4];sys.path.insert(0,str(root/'aws/shared'));written={}
        docs={'data/bagger-engine.json':{'tier_a':[{'symbol':'AAA','bagger_score':80,'price':10}]},
              'data/earnings-pead.json':{'all_qualifying':[],'summary':{}},
              'data/pead-signals.json':{'all_qualifying':[{'symbol':'AAA','metrics':{'streak':8,'latest_beat_pct':12.0,'days_since_earnings':20,'post_earnings_drift_pct':3}},
                                                          {'symbol':'BBB','metrics':{'streak':2,'latest_beat_pct':5}}]}}
        class S3:
            def get_object(self,Bucket,Key):
                if Key not in docs:raise KeyError(Key)
                return {'Body':io.BytesIO(json.dumps(docs[Key]).encode())}
            def put_object(self,**k):written[k['Key']]=json.loads(k['Body'])
        saved=sys.modules.get('boto3');fake=types.ModuleType('boto3');fake.client=lambda *a,**k:S3();sys.modules['boto3']=fake
        try:
            ns={'__name__':'os'};exec(compile((root/'aws/lambdas/justhodl-opportunity-screener/source/lambda_function.py').read_text(),'os','exec'),ns)
            ns['s3']=S3();ns['lambda_handler']({},None)
        finally:
            if saved is not None:sys.modules['boto3']=saved
            else:sys.modules.pop('boto3',None)
        out=written['screener/opportunity-screener.json'];row={r['symbol']:r for r in out['boom_candidates']}
        self.assertEqual(row['AAA']['signals_fired'],['bagger','pead']);self.assertNotIn('BBB',row)
        self.assertIn('1 confirmed by two engines or more',out['headline']);self.assertEqual(out['counts']['serial_beaters'],1)


if __name__=='__main__':unittest.main(verbosity=2)
