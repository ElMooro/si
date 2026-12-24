"""justhodl-research-backtest -- audit 2026-09-08 INST-11 tests (no AWS)."""
from __future__ import annotations
import importlib.util, sys, types, urllib.parse
from pathlib import Path
HERE = Path(__file__).resolve().parent
SRC = HERE.parent / "source" / "lambda_function.py"
sys.path.insert(0, str(HERE.parents[2] / "shared"))


def _load():
    fake = types.ModuleType("boto3"); fake.client = lambda *a, **k: types.SimpleNamespace()
    sys.modules["boto3"] = fake
    ms = types.ModuleType("managed_secret"); ms.managed_secret = lambda *a, **k: ""; sys.modules["managed_secret"] = ms
    spec = importlib.util.spec_from_file_location("rb_under_test", SRC); mod = importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)
    return mod


def test_critique_joins_only_when_available_at_decision_time(mod):
    sept = {"ticker": "X", "generated_at": "2026-09-08T10:00:00+00:00", "critique": {"disagreement_score": 80}}
    assert mod.critique_available_at(sept, "2026-08-01T00:00:00+00:00") is None, "September critique must not colour an August call"
    assert mod.critique_available_at(sept, "2026-09-08T12:00:00+00:00") is sept
    assert mod.critique_available_at({}, "2026-09-08") is None


def test_no_alpha_claim_without_significance_and_coverage(mod):
    calls = [{"disagreement_score": 10, "rating_diverges": False, "ticker_return_pct": 5.0, "alpha_pct": 3.0},
             {"disagreement_score": 90, "rating_diverges": True, "ticker_return_pct": -2.0, "alpha_pct": -4.0}]
    r = mod.build_ensemble_attribution(calls)
    assert r["alpha_spread_pct"] == 7.0 and r["significant"] is False and "no alpha claim" in r["interpretation"] or "too small" in r["interpretation"], r
    # 30 vs 30 with a clear, low-variance spread and full coverage -> significant
    big = [{"disagreement_score": 10, "rating_diverges": False, "ticker_return_pct": 5 + (i % 3), "alpha_pct": 4 + (i % 3)} for i in range(30)] + \
          [{"disagreement_score": 90, "rating_diverges": True, "ticker_return_pct": -3 + (i % 3), "alpha_pct": -4 + (i % 3)} for i in range(30)]
    r = mod.build_ensemble_attribution(big)
    assert r["significant"] is True and r["t_stat"] > 2 and r["ci95_spread_pct"][0] > 0, r


def test_rating_median_averages_the_middle_pair_and_preserves_zero(mod):
    local=_load()
    def result(values):
        rows=[{'rating':'BUY','ticker_return_pct':value,'alpha_pct':None,'days_held':1} for value in values]
        return local.aggregate_by_field(rows,'rating','rating')[0]
    assert result([0,10])['median_return_pct']==5
    assert result([-10,0,20])['median_return_pct']==0


def test_no_latest_regime_fallback_in_source(mod):
    src = SRC.read_text()
    assert 'latest_doc.get("regime_at_generation")' not in src
    assert '"regime_source"' in src and '"critique_source"' in src


def test_real_attribution_builder_returns_historical_rows_without_future_join(mod):
    docs = {"current":{"ticker":"X","generated_at":"2026-09-08T09:00:00Z","quote":{"price":120},"regime_at_generation":{"regime":"TODAY"}},
            "entry":{"ticker":"X","generated_at":"2026-08-01T09:00:00Z","quote":{"price":100},"verdict":{"rating":"BUY"}},
            "critic":{"ticker":"X","generated_at":"2026-09-08T09:00:00Z","critique":{"alternative_rating":"SELL","disagreement_score":99}}}
    mod.list_keys_under = lambda prefix: ["current"] if prefix == mod.RESEARCH_PREFIX else ["critic"]
    mod.read_s3_json = lambda key: docs[key]
    mod.list_history_for_ticker = lambda ticker:[("2026-08-01","entry")]
    rows=mod.build_per_call_attribution({"X":120},100,{"2026-08-01":100})
    assert len(rows)==2 and rows[0]["disagreement_score"] is None and rows[0]["regime_at_generation"] is None
    rows.sort(key=lambda r:r["alpha_pct"] if r["alpha_pct"] is not None else -999, reverse=True)
    assert rows[0]["alpha_pct"]==20
    critique={"generated_at":"2026-09-06T12:00:00+00:00"}
    assert mod.critique_available_at(critique,"2026-09-06T13:00:00+02:00") is None


def test_significance_requires_twenty_actual_alpha_pairs(mod):
    calls=[]
    for contested,vals in ((False,[4,6]),(True,[-4,-6])):
        for i in range(20):
            calls.append(dict(disagreement_score=90 if contested else 10,rating_diverges=contested,
                              ticker_return_pct=1,alpha_pct=vals[i] if i<2 else None))
    result=mod.build_ensemble_attribution(calls)
    assert result["significant"] is False and result["n_alpha_consensus"]==2


def test_validate_only_real_research_handler_writes_nothing(mod):
    docs={"current":{"ticker":"X","generated_at":"2026-09-08T09:00:00Z","quote":{"price":100},"verdict":{"rating":"BUY"}}}
    mod.list_keys_under=lambda prefix:["current"] if prefix==mod.RESEARCH_PREFIX else []
    mod.read_s3_json=lambda key:docs[key]
    mod.list_history_for_ticker=lambda ticker:[]
    mod.get_current_price=lambda ticker:110 if ticker=="X" else 100
    mod.build_spy_history=lambda *a:{"2026-09-08":100}
    def forbidden(**kw): raise AssertionError("write attempted in validate_only")
    mod.s3.put_object=forbidden
    result=mod.lambda_handler({"mode":"validate_only"},None)
    assert result["ok"] and result["validation_only"] and result["artifact_size_bytes"]>0,result


def test_repeated_full_document_reads_are_memoized_only_in_invocation(mod):
    local=_load()
    calls=[]
    class Body:
        def read(self): return b'{"all_fields":[0,false,null]}'
    local.s3.get_object=lambda **kwargs:(calls.append(kwargs) or {"Body":Body()})
    first=local.read_s3_json("fixture")
    second=local.read_s3_json("fixture")
    assert first==second=={"all_fields":[0,False,None]} and len(calls)==1
    local._document_cache={}
    local.read_s3_json("fixture")
    assert len(calls)==2


def test_deadline_exhaustion_never_publishes_or_returns_success(mod):
    local=_load()
    local._deadline=local.time.monotonic()-1
    try: local.read_s3_json("fixture")
    except RuntimeError as exc: assert str(exc)=="RESEARCH_DEADLINE_EXCEEDED_NO_PUBLICATION"
    else: raise AssertionError("Expired computation continued")


def test_compact_source_cache_keeps_every_attribution_input_and_row(mod):
    import json
    local=_load()
    current=local.RESEARCH_PREFIX+'X.json';history=local.HISTORY_PREFIX+'X/2026-08-01.json'
    critique=local.CRITIQUE_PREFIX+'X.json'
    entry={'ticker':'X','generated_at':'2026-08-01T09:00:00Z','available_at':'2026-08-01T09:00:00Z',
           'research_id':'r1','id':'fallback','quote':{'price':100,'provider_table':['ignored']*50000},
           'verdict':{'rating':'BUY','conviction_grade':'A','price_target_12m':140,'narrative':'ignored'*100000},
           'regime_at_generation':{'regime':'EXPANSION','unrelated_evidence':['ignored']*50000},
           'narrative':'ignored'*100000}
    latest={**entry,'generated_at':'2026-09-08T09:00:00Z','available_at':'2026-09-08T09:00:00Z','research_id':'r2'}
    critic={'ticker':'X','research_id':'r1','research_generated_at':entry['generated_at'],
            'generated_at':'2026-08-01T08:59:00Z','available_at':'2026-08-01T08:59:00Z',
            'critique':{'alternative_rating':'SELL','disagreement_score':80,'narrative':'ignored'*100000}}
    docs={current:latest,history:entry,critique:critic}
    local.list_keys_under=lambda prefix:[current] if prefix==local.RESEARCH_PREFIX else [critique]
    local.list_history_for_ticker=lambda ticker:[('2026-08-01',history)]
    local.read_s3_json=lambda key:docs[key]
    original=local.build_per_call_attribution({'X':120},110,{'2026-08-01':100,'2026-09-08':105})
    compact={key:local.attribution_fields(key,doc) for key,doc in docs.items()}
    assert len(json.dumps(compact))<2000
    local.read_s3_json=lambda key:compact[key]
    actual=local.build_per_call_attribution({'X':120},110,{'2026-08-01':100,'2026-09-08':105})
    assert actual==original and len(actual)==2 and actual[0]['disagreement_score']==80
    assert len(docs[history]['narrative'])>500000, 'source payload must remain unchanged'


def test_one_failed_spy_quote_does_not_blank_the_benchmark(mod):
    h={'2026-10-09':660.0,'2026-10-10':661.5}
    assert mod.benchmark_now(662.0,h)==(662.0,'quote')
    assert mod.benchmark_now(None,h)==(661.5,'close of 2026-10-10') and mod.benchmark_now(None,{})==(None,None)


def test_peer_price_cache_is_not_read_as_research(mod):
    page={"Contents":[{"Key":k} for k in ("equity-research/AAPL.json","equity-research/industry2/AAPL.json","equity-research/manifest.json")]}
    local=_load()
    local.s3=types.SimpleNamespace(get_paginator=lambda name:types.SimpleNamespace(paginate=lambda **kw:[page]))
    assert local.list_keys_under("equity-research/")==["equity-research/AAPL.json"]


def test_batch_prices_ask_a_hundred_at_a_time_and_skip_blanks(mod):
    local=_load(); local.FMP_KEY="k"; asked=[]
    def fake(url,timeout=15):
        syms=urllib.parse.unquote(url.split("symbols=")[1].split("&")[0]).split(","); asked.append(len(syms))
        return [{"symbol":x,"price":0 if x=="T7" else 2} for x in syms]
    local.http_get_json=fake
    got=local.batch_prices(["T%d"%i for i in range(250)])
    assert sorted(asked)==[50,100,100] and len(got)==249 and "T7" not in got and got["T8"]==2.0


if __name__ == "__main__":
    mod = _load()
    tests = [(k, v) for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for name, fn in tests:
        fn(mod); print("ok", name)
    print("research-backtest tests passed: %d" % len(tests))
