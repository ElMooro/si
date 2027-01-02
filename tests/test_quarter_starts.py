"""Quarter starts worked out from date / fiscalYear / period when the source states no startDate."""
from datetime import date, timedelta
from pathlib import Path
import ast
import importlib.util
import json
import unittest

ROOT=Path(__file__).resolve().parents[1]/'aws/lambdas'
FILES={'earnings':'justhodl-earnings-quality/source/earnings_measurements.py','capex':'justhodl-capex-pulse/source/capex_measurements.py',
       'inventory':'justhodl-inventory-drawdown/source/inventory_measurements.py','revenue':'justhodl-revenue-acceleration/source/revenue_observations.py',
       'buyback':'justhodl-buyback-engine/source/buyback_measurements.py'}


def load(name):
    spec=importlib.util.spec_from_file_location('quarter_starts_'+name,ROOT/FILES[name]);module=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module);return module


M={name:load(name) for name in FILES}
# A 52 week year (Apple-like) and a calendar year, newest first, with the ninth quarter that dates the eighth.
WEEKS=[('2026-09-26','2026','Q4'),('2026-06-27','2026','Q3'),('2026-03-28','2026','Q2'),('2025-12-27','2026','Q1'),('2025-09-27','2025','Q4'),
       ('2025-06-28','2025','Q3'),('2025-03-29','2025','Q2'),('2024-12-28','2025','Q1'),('2024-09-28','2024','Q4')]
MONTHS=[('2026-09-30','2026','Q3'),('2026-06-30','2026','Q2'),('2026-03-31','2026','Q1'),('2025-12-31','2025','Q4'),('2025-09-30','2025','Q3'),
        ('2025-06-30','2025','Q2'),('2025-03-31','2025','Q1'),('2024-12-31','2024','Q4'),('2024-09-30','2024','Q3')]


def rows(periods,**values):
    """The provider's own shape: no startDate key anywhere."""
    out=[]
    for i,(end,year,period) in enumerate(periods):
        filing=(date.fromisoformat(end)+timedelta(days=30)).isoformat()
        out.append({'date':end,'symbol':'TEST','reportedCurrency':'USD','cik':'0000000001','filingDate':filing,'acceptedDate':filing+' 08:05:15',
                    'fiscalYear':year,'period':period,**{k:(v[i] if isinstance(v,list) else v) for k,v in values.items()}})
    return out


def earnings(periods,change=None):
    a={'income':rows(periods,netIncome=100,revenue=1000,grossProfit=500),
       'cash_flow':rows(periods,operatingCashFlow=150,netCashProvidedByOperatingActivities=150,capitalExpenditure=-50),
       'balance_sheet':rows(periods,totalAssets=1000,netReceivables=100)}
    if change:change(a)
    return M['earnings'].dossier('TEST',{k:{'status':'received','response':v} for k,v in a.items()},'2026-12-23')


class Tests(unittest.TestCase):
    def test_every_engine_holds_the_same_rule(self):
        texts=set()
        for path in FILES.values():
            source=(ROOT/path).read_text()
            texts.add(next(ast.get_source_segment(source,n) for n in ast.parse(source).body if isinstance(n,ast.FunctionDef) and n.name=='quarter_starts'))
        self.assertEqual(len(texts),1)

    def test_start_is_the_day_after_the_previous_fiscal_quarter_ended(self):
        f=M['earnings'].quarter_starts
        self.assertEqual([str(d) if d else None for d in f(rows(WEEKS))][:4],['2026-06-28','2026-03-29','2025-12-28','2025-09-28'])
        self.assertIsNone(f(rows(WEEKS))[-1])
        self.assertEqual([str(d) for d in f(rows(MONTHS))[:3]],['2026-07-01','2026-04-01','2026-01-01'])
        self.assertEqual([str(d) if d else None for d in f(list(reversed(rows(MONTHS))))][-1],'2026-07-01')

    def test_a_gap_a_wrong_label_another_issuer_or_a_stated_start_is_left_alone(self):
        f=M['earnings'].quarter_starts
        gap=rows(MONTHS);del gap[1];self.assertIsNone(f(gap)[0]);self.assertIsNotNone(f(gap)[1])
        for key,value in (('fiscalYear','2025'),('period','Q4'),('period','FY'),('cik','2'),('symbol','OTHER')):
            r=rows(MONTHS);r[0][key]=value;self.assertIsNone(f(r)[0],(key,value));self.assertIsNotNone(f(r)[1])
        for key,value in (('startDate',None),('startDate','2026-07-01'),('date','2026-02-30'),('date','2026-06-30')):
            r=rows(MONTHS);r[0][key]=value;self.assertEqual(f(r),[None]*9,(key,value))
        far=rows(MONTHS);far[0]['date']='2026-12-31';self.assertIsNone(f(far)[0])
        self.assertEqual(f(None),[]);self.assertEqual(f([None]),[None])

    def test_earnings_aligns_both_calendars_and_the_year_before(self):
        for periods in (WEEKS,MONTHS):
            p=earnings(periods);w=p['windows'];self.assertTrue(w['current']['aligned']);self.assertTrue(w['current']['annual_prior_aligned'])
            self.assertEqual(p['amounts']['net_income'],400);self.assertEqual(p['amounts']['free_cash_flow_derived'],400)
            self.assertEqual(p['measurements']['cash_conversion_ratio'],1.5);self.assertEqual(p['measurements']['dsri_reported'],1)
            self.assertIsNone(p['quality_score'])
        p=earnings(MONTHS[:8]);self.assertTrue(p['windows']['current']['aligned']);self.assertFalse(p['windows']['current']['annual_prior_aligned'])
        self.assertNotIn('dsri_reported',p['measurements'])
        p=earnings(MONTHS,lambda a:a['income'].pop(1));self.assertEqual(p['amounts'],{})

    def test_capex_year_change_uses_two_whole_years_only(self):
        spend=[-30]*4+[-20]*5
        for periods in (WEEKS,MONTHS):
            r=M['capex'].dossier('TEST',rows(periods,capitalExpenditure=[v*10**9 for v in spend]),{},'2026-12-23')
            self.assertEqual((r['capex_ttm_b'],r['yoy_pct'],r['asof']),(120.0,50.0,periods[0][0]))
        r=M['capex'].dossier('TEST',rows(MONTHS[:8],capitalExpenditure=-1),{},'2026-12-23');self.assertIsNone(r['yoy_pct'])

    def stock(self,periods,days,**extra):
        source=rows(periods,daysOfInventoryOutstanding=days,**extra)
        for r in source:del r['cik']                                  # the provider's metric rows carry none
        return M['inventory'].stock('TEST',{'response':source},{},'2026-12-23')

    def test_inventory_days_against_the_same_quarter_a_year_earlier(self):
        out=self.stock(WEEKS[:8],[60,1,1,1,40,1,1,1]);self.assertEqual((out['dio_chg_pct'],out['dio_4q_ago'],out['comparison']['prior_date']),(50,40,'2025-09-27'))
        out=self.stock(WEEKS[:8],[0,1,1,1,40,1,1,1]);self.assertIsNone(out['dio_chg_pct']);self.assertEqual(out['comparison']['status'],'zero_inventory_days_unverified')
        long=[('2026-10-03','2026','Q4')]+WEEKS[1:8]                   # 14 weeks against 13
        self.assertIsNone(self.stock(long,[60,1,1,1,40,1,1,1])['dio_chg_pct'])

    def revenue(self,periods,values):
        raw=json.dumps(rows(periods,revenue=values)).encode();m=M['revenue']
        member={'ticker':'TEST','raw':{},'source_index':0}
        return m.dossier(member,[m.envelope(raw,'income-statement','2026-12-23T00:00:00+00:00')],'2026-12-23')['period_comparisons']

    def test_revenue_growth_is_on_the_year_and_totals_are_four_quarters(self):
        for periods in (WEEKS,MONTHS):
            c=self.revenue(periods,[200,150,130,120,100,100,100,100,1])
            self.assertEqual([round(x['yoy']['changes']['revenue']['pct_positive_base'],6) for x in c[:4]],[100,50,30,20])
            self.assertEqual(c[0]['revenue_growth_acceleration_pp'],50);self.assertEqual(c[0]['consecutive_acceleration_intervals'],3)
            self.assertEqual(c[0]['ttm_revenue'],600);self.assertEqual(round(c[0]['sequential']['changes']['revenue']['pct_positive_base'],3),33.333)
        long=[('2026-10-03','2026','Q4')]+WEEKS[1:];self.assertIsNone(self.revenue(long,[200]*9)[0]['yoy'])

    def test_buyback_year_total(self):
        r=rows(MONTHS[:5],commonStockRepurchased=-10)
        p=M['buyback'].dossier('TEST',[{'symbol':'TEST','cik':'1'}],r,[],[],'2026-12-23')
        self.assertEqual(p['gross_repurchases_ttm'],40)
        self.assertIsNone(M['buyback'].dossier('TEST',[{'symbol':'TEST','cik':'1'}],r[:4],[],[],'2026-12-23')['gross_repurchases_ttm'])


if __name__=='__main__':unittest.main(verbosity=2)
