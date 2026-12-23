"""Yahoo's live bar beside an empty daily bar of the same session must not blank the market (^AXJO, 2026-12-23)."""
import json, sys, pathlib, unittest
R=pathlib.Path(__file__).resolve().parents[4]
sys.path[:0]=[str(R/'aws/lambdas/justhodl-fifx-vol-migration/source'),str(R/'aws/shared'),str(R/'tests')]
import fifx_candidate as c, verify_fifx_arithmetic as v, test_fifx_candidate as fx

def doc(tail):
    q=fx.quote('^AXJO',n=560); r=q['chart']['result'][0]; t=r['timestamp']; a=r['indicators']['quote'][0]
    for step,value in tail:
        t.append(t[-1]+step)
        for k in a: a[k].append(value)
    return json.dumps(q).encode()

class T(unittest.TestCase):
    def build(self,tail):
        raw=doc(tail); rec=fx.receipt('^AXJO',raw); out=c.build_source('^AXJO',raw,rec,fx.NOW)
        v.verify(out,raw,rec); return out
    def test_empty_duplicate_is_set_aside(self):
        base=self.build([]); q=json.loads(doc([])); last=q['chart']['result'][0]['indicators']['quote'][0]['close'][-1]
        raw=doc([]); d=json.loads(raw); r=d['chart']['result'][0]
        for a in r['indicators']['quote'][0].values(): a[-1]=None; a.append(last)
        r['timestamp'].append(r['timestamp'][-1]+60)
        raw=json.dumps(d).encode(); rec=fx.receipt('^AXJO',raw); out=c.build_source('^AXJO',raw,rec,fx.NOW); v.verify(out,raw,rec)
        self.assertNotEqual(out['quality']['status'],'invalid_original_schema')
        self.assertEqual(out['last_calculated']['estimate'],base['last_calculated']['estimate'])
        self.assertEqual(len({x['date'] for x in out['original_rows']}),len(out['original_rows']))
    def test_two_priced_bars_stay_refused(self):
        raw=doc([(60,100.5)]); rec=fx.receipt('^AXJO',raw); out=c.build_source('^AXJO',raw,rec,fx.NOW)
        self.assertEqual(out['quality']['status'],'invalid_original_schema')
if __name__=='__main__': unittest.main()
