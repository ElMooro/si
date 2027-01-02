from pathlib import Path
import importlib.util,json,subprocess,sys

ROOT=Path(__file__).resolve().parents[2]


def test_historical_options_gate_and_current_complete_consumer_closures():
    path=ROOT/'aws/ops/staged/ops_6320_options_normal_publication.py'
    spec=importlib.util.spec_from_file_location('options_complete_closure',path)
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    from release_package_evidence import shared_imports
    baselines=json.loads((ROOT/'docs/audit/2026-09-28/options-flow-original-baseline.json').read_bytes())['actual_producers']
    actual={}
    for fn,sha in module.EXPECTED.items():
        source=ROOT/'aws/lambdas'/fn/'source'
        files=[ROOT/p for p in subprocess.check_output(['git','ls-files',str(source.relative_to(ROOT))],cwd=ROOT,text=True).splitlines()]
        closure={p.relative_to(source).as_posix() for p in files}
        closure.update(p.name for p in shared_imports(ROOT,files) if not (source/p.name).exists())
        closure-={'copp_gate.py','copp_gate_docs.py'}  # 2027-01-02: the Copp switch, every engine that suggests buying carries it
        historical=json.loads((ROOT/'tests/fixtures/ticker-coverage/historical-options-source-closure.json').read_bytes())['packages'][fn]
        assert historical['commit']==sha
        prior_members=set(historical['members'])
        additions={'ticker_coverage_context.py'} if fn in ('justhodl-best-ideas','justhodl-flow-confluence','justhodl-options-confluence') else set()
        assert closure==prior_members|additions,(fn,closure,prior_members)
        assert module.COUNTS[fn]==len(prior_members),(fn,module.COUNTS[fn],prior_members)
        if additions:
            current_path=ROOT/('aws/ops/staged/ops_6437_crypto_funding_archive_acceptance.py' if fn=='justhodl-options-confluence' else 'aws/ops/staged/ops_6420_ticker_coverage_acceptance.py')
            current_spec=importlib.util.spec_from_file_location('current_coverage_closure',current_path)
            current=importlib.util.module_from_spec(current_spec);current_spec.loader.exec_module(current)
            assert current.EXPECTED_SOURCE_COUNTS[fn]==len(closure)
            # Native acceptance pins bytes when dispatched; this permanent gate checks
            # complete member coverage, not obsolete bytes after a future source edit.
            member_paths={(source/member if (source/member).exists() else ROOT/'aws/shared'/member).relative_to(ROOT).as_posix() for member in closure}
            assert member_paths <= set(current.SOURCE_HASHES)
        cfg=baselines[fn]['runtime']
        mapping={'function_name':'FunctionName','runtime':'Runtime','handler':'Handler','timeout':'Timeout',
            'memory_mb':'MemorySize','architectures':'Architectures','role':'Role'}
        actual[fn]={k:cfg[v] for k,v in mapping.items()}
        actual[fn].update(ephemeral_storage_mb=cfg['EphemeralStorage']['Size'],schedules=baselines[fn]['schedules'],
            receipt={'status':'matched','commit':sha},source_files_checked=len(prior_members))
    module.check_packages(actual,baselines)
    actual['justhodl-best-ideas']['source_files_checked']=5
    try:module.check_packages(actual,baselines)
    except ValueError:pass
    else:raise AssertionError('Incomplete Best Ideas source closure accepted')
