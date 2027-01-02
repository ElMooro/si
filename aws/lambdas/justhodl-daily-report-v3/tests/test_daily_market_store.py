from copy import deepcopy
from datetime import datetime
import gzip
import hashlib
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import patch
from urllib.parse import urlencode

ROOT=Path(__file__).resolve().parents[4]
sys.path[:0]=[str(ROOT/'aws/shared'),str(ROOT/'aws/shared/tests'),str(Path(__file__).resolve().parents[1]/'source')]
import daily_market_store as market
import daily_macro_store as store
from daily_market_model import CONTRACT
from evidence_store import capture
from test_daily_market_model import stock, coins, NOW
from test_daily_macro_store import client
from test_daily_macro_model import auxiliary


def retained(s3):
    eq=stock();cr=coins()
    equrl='https://api.polygon.io/v2/aggs/ticker/AAA/range/1/day/2025-08-13/2026-09-17?adjusted=true&sort=desc&limit=50000'
    crurl='https://api.coingecko.com/api/v3/coins/markets?'+urlencode({**cr['request'],'sparkline':'false'})
    for provider,entry,url in [('polygon',eq,equrl),('coingecko',cr,crurl)]:
        raw=json.dumps(entry['response']).encode()
        entry['evidence']=capture(s3,'test',provider,url,raw,datetime.fromisoformat(NOW))
    return {'contract':CONTRACT,'universe':['AAA'],'equities':{'AAA':eq},'crypto':cr,'errors':{}}


class MarketStoreTests(unittest.TestCase):
    def test_real_original_readback_and_tamper_prevent_publication(self):
        s3=client();sources=retained(s3)
        reader=lambda key:gzip.decompress(s3.objects[key])
        self.assertEqual(market.verify_sources(sources,reader),2)
        tampered=deepcopy(sources);tampered['equities']['AAA']['response']['results'][0]['c']=999
        with self.assertRaisesRegex(ValueError,'differs from original'):market.verify_sources(tampered,reader)
        tampered=deepcopy(sources);tampered['equities']['AAA']['request']['symbol']='BBB'
        with self.assertRaisesRegex(ValueError,'request identity'):market.verify_sources(tampered,reader)
        s3.objects[sources['equities']['AAA']['evidence']['key']]=gzip.compress(b'{}')
        aux=auxiliary();aux['market_sources']=sources
        with self.assertRaisesRegex(ValueError,'original bytes'):store.run(s3,'test',lambda:aux)
        self.assertNotIn(store.CURRENT,s3.puts)

    def test_base_includes_exact_market_compiler_and_reproducible_prices(self):
        s3=client();aux=auxiliary();aux['market_sources']=retained(s3)
        # Source fixture clock is 22:00; use same stamp for deterministic output.
        aux['collected_at']=NOW
        with patch.object(store,'datetime') as dt:
            dt.now.return_value=datetime.fromisoformat(NOW)
            result=store.run(s3,'test',lambda:aux)
        out=json.loads(s3.objects[store.CURRENT])
        self.assertEqual(out['stocks']['AAA']['quality']['status'],'fresh')
        self.assertIsNone(out['stocks']['AAA']['score']);self.assertFalse(out['sizing_eligible'])
        self.assertEqual(out['crypto_by_id']['coin-one']['provider_id'],'coin-one')
        manifest=json.loads(s3.objects[result['replay']['manifest_key']])
        ref=manifest['compilers']['daily_market_model'];self.assertEqual(hashlib.sha256(s3.objects[ref['key']]).hexdigest(),ref['sha256'])
        from daily_macro_model import build,digest
        inputs=json.loads(s3.objects[manifest['input']['key']])
        self.assertEqual(digest(build(inputs['macro'],inputs['auxiliary'],NOW)),manifest['output_sha256'])

    def test_collector_preserves_request_originals_and_safe_failure_codes(self):
        s3=client();eq=stock();coin=coins();calls=[]
        def fake_fetch(url,headers,deadline):
            calls.append((url,headers))
            if '/BBB/' in url:raise TimeoutError('credential=must-not-escape')
            return json.dumps(coin['response'] if 'coingecko' in url else eq['response']).encode(),datetime.fromisoformat(NOW)
        # The fleet's switch is pinned: with credentials on hand this test would read the live one, and on "first" the real
        # warehouse answers a real ticker before the fixture provider is asked (the deploy gate of 2026-12-06 22:52 UTC).
        with patch.object(market,'fetch',fake_fetch),patch.object(market,'datetime') as dt,patch.object(market,'warehouse_mode',lambda:'auto'):
            dt.now.return_value=datetime.fromisoformat(NOW)
            got=market.collect(s3,'test',['AAA','BBB'],{},'fixture-provider-key')
        self.assertEqual(got['errors'],{'BBB':'TimeoutError'})
        self.assertEqual(got['equities']['AAA']['request']['end'],'2026-09-17')
        self.assertTrue(all('apiKey=' not in url for url,_ in calls))
        self.assertNotIn('fixture-provider-key',json.dumps(got))
        self.assertEqual(got['crypto']['response'][0]['last_updated'],'2026-09-18T21:59:00Z')
        self.assertEqual(market.verify_sources(got,lambda k:gzip.decompress(s3.objects[k])),2)

    # ---- the warehouse as a provider under its own name (Khalid, 2026-12-02: the research archive names the warehouse)
    def warehouse_body(self):
        body=dict(stock()['response']);body['stand_in']={'source':'fmp-price-bank','newest':'2026-09-17','not_carried':['vw','n']}
        return json.dumps(body,separators=(',',':')).encode()

    def refused(self,code=403):
        import urllib.error
        def fake_fetch(url,headers,deadline):
            if 'coingecko' in url:return json.dumps(coins()['response']).encode(),datetime.fromisoformat(NOW)
            self.asked.append(url)
            raise urllib.error.HTTPError(url,code,'Forbidden',None,None)
        return fake_fetch

    def test_a_refusal_is_answered_by_the_warehouse_and_retained_under_its_own_name(self):
        import massive_standin
        s3=client();self.asked=[];body=self.warehouse_body();handed=[]
        def stand_in(url,now=None):
            handed.append(url)
            return body if '/AAA/' in url else None
        with patch.object(market,'fetch',self.refused()),patch.object(market,'datetime') as dt,patch.object(massive_standin,'stand_in',stand_in),patch.object(market,'warehouse_mode',lambda:'auto'):
            dt.now.return_value=datetime.fromisoformat(NOW)
            got=market.collect(s3,'test',['AAA','BBB'],{'AAA':'Alpha'},'fixture-provider-key')
        self.assertEqual(got['errors'],{'BBB':'HTTP_403'},'a stock the warehouse has no answer for keeps the refusal')
        self.assertEqual(len(self.asked),2,'Polygon was asked first for both')
        self.assertTrue(all('apiKey' not in u and 'fixture-provider-key' not in u for u in handed))
        item=got['equities']['AAA'];ev=item['evidence']
        self.assertEqual((ev['provider'],item['name']),('warehouse','Alpha'))
        self.assertTrue(ev['key'].startswith('data/evidence/warehouse/') and 'polygon' not in ev['key'])
        self.assertEqual(ev['source_url'],'https://justhodl-dashboard-live.s3.amazonaws.com/data/warm/fmp/historical-price-eod-full/AAA.json.gz?symbol=AAA&range=2025-08-13_2026-09-17&sort=desc&limit=50000')
        self.assertEqual(gzip.decompress(s3.objects[ev['key']]),body,'the bytes kept are the warehouse answer itself')
        self.assertNotIn('fixture-provider-key',json.dumps(got))
        reader=lambda key:gzip.decompress(s3.objects[key])
        self.assertEqual(market.verify_sources(got,reader),2)
        from daily_market_model import build
        out=build(got,NOW)
        row=out['stocks']['AAA']
        self.assertEqual((row['evidence']['provider'],row['date'],row['quality']['status']),('warehouse','2026-09-17','fresh'))
        self.assertEqual(row['price_kind'],'completed ET daily close from the warehouse end-of-day files')
        self.assertIn('spin-offs as its provider treats them',row['adjustment'])
        self.assertEqual(out['quality']['errors'],{'BBB':'HTTP_403'})
        # the same bars under Polygon's name are the same measurements: only the wording of where they came from differs
        named=build({'contract':CONTRACT,'universe':['AAA'],'equities':{'AAA':stock()},'crypto':None,'errors':{}},NOW)['stocks']['AAA']
        worded=('evidence','price_kind','identity_scope','adjustment','name')
        self.assertEqual({k:v for k,v in row.items() if k not in worded},{k:v for k,v in named.items() if k not in worded})
        self.assertEqual((named['price_kind'],named['adjustment']),('completed ET daily aggregate close','split_adjusted_current_retrieved_vintage'))

    def test_a_session_still_forming_is_not_retained_as_a_completed_day(self):
        import massive_standin
        body=json.loads(self.warehouse_body());body['stand_in']['source']='fmp-price-bank+forming-bar'
        body=json.dumps(body,separators=(',',':')).encode()
        for forming,kept in ((('2026-09-18',1,1,1,1,1),True),(('2026-09-17',1,1,1,1,1),False),(None,False)):
            s3=client();self.asked=[]
            with patch.object(market,'fetch',self.refused()),patch.object(market,'datetime') as dt,patch.object(massive_standin,'stand_in',lambda url,now=None:body),patch.object(massive_standin,'_forming',lambda ticker:forming),patch.object(market,'warehouse_mode',lambda:'auto'):
                dt.now.return_value=datetime.fromisoformat(NOW)
                got=market.collect(s3,'test',['AAA'],{},'fixture-provider-key')
            # the window ends 2026-09-17: a forming bar of a later day was cut off by the window; one of that day or earlier is in it
            self.assertEqual('AAA' in got['equities'],kept,forming)
            if not kept:
                self.assertEqual(got['errors'],{'AAA':'HTTP_403'})
                self.assertFalse(any('/warehouse/' in key for key in s3.objects),'nothing of it was retained')

    def test_neither_provider_is_ever_retained_or_read_under_the_others_name(self):
        from daily_market_model import build,equity
        s3=client();body=self.warehouse_body()
        # a warehouse answer filed as Polygon's: refused by the compiler
        fake=stock();fake['response']=json.loads(body)
        with self.assertRaisesRegex(ValueError,'origin differs'):equity(fake,NOW)
        # Polygon's bytes filed as the warehouse's: refused by the compiler and by the replay check
        eq=stock();raw=json.dumps(eq['response']).encode()
        from daily_market_model import equity_source_url
        eq['evidence']=capture(s3,'test','warehouse',equity_source_url('warehouse',eq['request']),raw,datetime.fromisoformat(NOW))
        with self.assertRaisesRegex(ValueError,'origin differs'):equity(eq,NOW)
        sources={'contract':CONTRACT,'universe':['AAA'],'equities':{'AAA':eq},'crypto':None,'errors':{}}
        with self.assertRaisesRegex(ValueError,'origin differs'):market.verify_sources(sources,lambda key:gzip.decompress(s3.objects[key]))
        self.assertEqual(build(sources,NOW)['quality']['errors']['AAA'],'INVALID_SOURCE_RESPONSE')
        # a warehouse original whose address names another stock or another window is not this request's original
        good=stock();good['response']=json.loads(body)
        good['evidence']=capture(s3,'test','warehouse',equity_source_url('warehouse',{**good['request'],'symbol':'BBB'}),body,datetime.fromisoformat(NOW))
        sources['equities']['AAA']=good
        with self.assertRaisesRegex(ValueError,'request identity'):market.verify_sources(sources,lambda key:gzip.decompress(s3.objects[key]))
        with self.assertRaisesRegex(ValueError,'market provider differs'):equity_source_url('yahoo',good['request'])
        other=stock();other['evidence']['provider']='yahoo'
        with self.assertRaisesRegex(ValueError,'unsupported equity provider'):equity(other,NOW)

    def test_the_fleets_switch_puts_the_warehouse_first_and_other_failures_stay_failures(self):
        import massive_standin
        body=self.warehouse_body()
        for how,held,asked,provider in (('first',True,0,'warehouse'),('off',True,0,'warehouse'),('first',False,1,None),('auto',True,1,'warehouse')):
            s3=client();self.asked=[]
            with patch.object(market,'fetch',self.refused()),patch.object(market,'datetime') as dt,patch.object(massive_standin,'stand_in',lambda url,now=None:body if held else None),patch.object(market,'warehouse_mode',lambda:how):
                dt.now.return_value=datetime.fromisoformat(NOW)
                got=market.collect(s3,'test',['AAA'],{},'fixture-provider-key')
            self.assertEqual(len(self.asked),asked,how)
            self.assertEqual(got['equities'].get('AAA',{}).get('evidence',{}).get('provider'),provider,how)
            if provider is None:self.assertEqual(got['errors'],{'AAA':'HTTP_403'})
        # a failure that is not a refusal is not papered over: the warehouse is not asked in its place
        s3=client();self.asked=[];called=[]
        with patch.object(market,'fetch',self.refused(500)),patch.object(market,'datetime') as dt,patch.object(massive_standin,'stand_in',lambda url,now=None:called.append(url) or body),patch.object(market,'warehouse_mode',lambda:'auto'):
            dt.now.return_value=datetime.fromisoformat(NOW)
            got=market.collect(s3,'test',['AAA'],{},'fixture-provider-key')
        self.assertEqual((got['errors'],called),({'AAA':'HTTP_500'},[]))
        # with the warehouse first no credential is needed for what it holds; without one the rest says so
        s3=client();self.asked=[]
        with patch.object(market,'fetch',self.refused()),patch.object(market,'datetime') as dt,patch.object(massive_standin,'stand_in',lambda url,now=None:body if '/AAA/' in url else None),patch.object(market,'warehouse_mode',lambda:'first'):
            dt.now.return_value=datetime.fromisoformat(NOW)
            got=market.collect(s3,'test',['AAA','BBB'],{},'')
        self.assertEqual((sorted(got['equities']),got['errors'],self.asked),(['AAA'],{'BBB':'MISSING_PROVIDER_CREDENTIAL'},[]))
        self.assertEqual(market.warehouse_mode() in ('auto','first','off'),True)


if __name__=='__main__':unittest.main()
