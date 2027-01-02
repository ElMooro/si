"""A native private publisher cannot precede its exact retained Worker protocol."""
from pathlib import Path
import copy
import hashlib
import io
import json
import runpy
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]
SCOPE = runpy.run_path(str(ROOT/'scripts/check_worker_prerequisite.py'))


def refuses(fn):
    try: fn()
    except SCOPE['PrerequisiteError']: pass
    else: raise AssertionError('Unproven prerequisite accepted')


def fixture(root):
    capture = b'{"complete_invented_code_capture":true}\n'
    path = 'aws/ops/reports/worker-source/release-123.json'
    (root/path).parent.mkdir(parents=True); (root/path).write_bytes(capture)
    expected = {'commit': 'a'*40, 'repository_files': {'synthetic.js': {'bytes': 1, 'sha256': 'b'*64}}}
    receipt = {**copy.deepcopy(expected), 'contract': 'worker-release.v1', 'status': 'matched', 'worker': SCOPE['WORKER'],
        'source_active_version_binding_verified': True, 'intended_repo_build_verified': True,
        'capture_artifact': {'path': path, 'sha256': hashlib.sha256(capture).hexdigest()}}
    (root/SCOPE['KEY']).parent.mkdir(parents=True); (root/SCOPE['KEY']).write_text(json.dumps(receipt), encoding='utf-8')
    return receipt, expected


def test_ordered_worker_prerequisite_requires_complete_current_source_and_retained_capture():
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory); receipt, expected = fixture(root)
        result = SCOPE['validate'](receipt, expected, root)
        assert result['commit'] == 'a'*40 and result['worker_invocations'] == result['private_reads'] == 0
        for key, value in [('commit', 'c'*40), ('status', 'queued'), ('worker', 'other'), ('source_active_version_binding_verified', 1),
                           ('intended_repo_build_verified', False), ('repository_files', {})]:
            bad = copy.deepcopy(receipt); bad[key] = value
            refuses(lambda: SCOPE['validate'](bad, expected, root))
        for size in [True, 1.0]:
            bad = copy.deepcopy(receipt); bad['repository_files']['synthetic.js']['bytes'] = size
            refuses(lambda: SCOPE['validate'](bad, expected, root))
        (root/receipt['capture_artifact']['path']).write_bytes(b'truncated')
        refuses(lambda: SCOPE['validate'](receipt, expected, root))


def test_ordered_worker_prerequisite_uses_only_exact_public_receipt_and_closes_body():
    seen = []
    class Client:
        def __init__(self, raw, metadata=None): self.body = io.BytesIO(raw); self.metadata = metadata or {}
        def get_object(self, **request): seen.append(request); return {'Body': self.body, **self.metadata}
    client = Client(b'{"complete":true}', {'ContentLength': 17})
    assert SCOPE['read_receipt'](client, time.monotonic()+20) == {'complete': True}; assert client.body.closed
    assert seen == [{'Bucket': 'justhodl-dashboard-live', 'Key': 'data/ops/releases/worker-justhodl-data-proxy.json'}]
    for raw, metadata in [(b'{}', {'ContentLength': True}), (b'{}', {'ContentLength': 3}), (b'{}', {'ContentEncoding': 'gzip'}),
                          (b'{"a":1,"a":2}', {}), (b'\xff', {}), (b' '*2_000_001, {}),
                          (b'{"x":1e999}', {}), (b'{"x":"\\ud800"}', {})]:
        client = Client(raw, metadata); refuses(lambda: SCOPE['read_receipt'](client, time.monotonic()+20)); assert client.body.closed


def test_ordered_worker_source_identity_refuses_uncommitted_build_inputs():
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory); git, release = repository(root)
        source = root/SCOPE['WORKER_PATH']/'src'
        identity = SCOPE['source_identity'](root)
        assert identity['commit'] == release
        (source/'unexpected.js').write_text('export const unexpected = true;\n', encoding='utf-8')
        refuses(lambda: SCOPE['source_identity'](root))
        (source/'unexpected.js').unlink()
        (source/'portfolio-publication.js').write_text('export const changed = true;\n', encoding='utf-8')
        refuses(lambda: SCOPE['source_identity'](root))


def test_ordered_worker_check_occurs_before_native_code_or_schedule_mutation():
    shell = (ROOT/'scripts/deploy_lambdas.sh').read_text(encoding='utf-8')
    guard = shell.index('scripts/check_worker_prerequisite.py')
    assert shell.index('if [ "$fn" = "justhodl-portfolio-risk" ]') < guard < shell.index('aws lambda update-function-code')
    assert guard < shell.index('scripts/protect_lambda_alias.py')
    source = (ROOT/'scripts/check_worker_prerequisite.py').read_text(encoding='utf-8')
    assert '.invoke(' not in source and '.put_object(' not in source
    assert 'scripts/check_worker_prerequisite.py' in (ROOT/'.github/workflows/deploy-lambdas.yml').read_text(encoding='utf-8')


def test_snapshot_requires_its_complete_worker_adapter_and_exact_receipt():
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory); receipt, expected = fixture(root)
        assert SCOPE['validate'](receipt, expected, root, 'justhodl-portfolio-snapshot')['function']=='justhodl-portfolio-snapshot'
        refuses(lambda:SCOPE['validate'](receipt, expected, root, 'other'))
    with tempfile.TemporaryDirectory() as directory:
        root=Path(directory);git,_=repository(root,snapshot=False);source=root/SCOPE['WORKER_PATH']/'src'
        refuses(lambda:SCOPE['source_identity'](root,'justhodl-portfolio-snapshot'))
        (source/'portfolio-snapshot.js').write_text('export const syntheticSnapshot = true;\n',encoding='utf-8')
        release=commit(git,'Synthetic snapshot');retain(root,git,release)
        assert SCOPE['source_identity'](root,'justhodl-portfolio-snapshot')['commit']==release


def test_snapshot_origin_check_is_read_only_and_never_returns_environment_values():
    calls=[]
    class Native:
        def __init__(self,value):self.value=value
        def get_function_configuration(self,**request):calls.append(request);return self.value
    for value in ({},{'Environment':{'Variables':{}}},{'Environment':{'Variables':{'PRIVATE_ARTIFACT_PROXY':SCOPE['SNAPSHOT_ORIGIN']+'/'}}}):
        assert SCOPE['check_snapshot_origin'](Native(value)) is True
    for value in ({'Environment':None},{'Environment':{'Error':{'Code':'Unavailable'}}},{'Environment':{'Variables':{'PRIVATE_ARTIFACT_PROXY':'https://invented.invalid'}}},{'Environment':{'Variables':{'PRIVATE_ARTIFACT_PROXY':False}}}):
        refuses(lambda:SCOPE['check_snapshot_origin'](Native(value)))
    assert all(call=={'FunctionName':'justhodl-portfolio-snapshot'} for call in calls)


def test_snapshot_prerequisite_runs_before_deploy_using_the_exact_function_identity():
    shell=(ROOT/'scripts/deploy_lambdas.sh').read_text(encoding='utf-8')
    guard=shell.index('scripts/check_worker_prerequisite.py --function "$fn"')
    assert shell.index('[ "$fn" = "justhodl-portfolio-snapshot" ]')<guard<shell.index('aws lambda update-function-code')


def commit(git, message):
    git('add', '.')
    git('-c', 'user.name=Synthetic', '-c', 'user.email=synthetic@example.invalid', 'commit', '-m', message)
    return git('rev-parse', 'HEAD').decode().strip()


def retain(root, git, release):
    paths = [SCOPE['WORKER_PATH'], *SCOPE['TOOLS']]
    names = git('ls-files', '-z', '--', *paths).decode().split('\0')
    files = {name: {'bytes': len((root/name).read_bytes()), 'sha256': hashlib.sha256((root/name).read_bytes()).hexdigest()} for name in names if name}
    capture = b'{"complete_invented_code_capture":true}\n'
    path = 'aws/ops/reports/worker-source/release-123.json'
    (root/path).parent.mkdir(parents=True, exist_ok=True); (root/path).write_bytes(capture)
    receipt = {'commit': release, 'repository_files': files, 'contract': 'worker-release.v1', 'status': 'matched', 'worker': SCOPE['WORKER'],
               'source_active_version_binding_verified': True, 'intended_repo_build_verified': True,
               'capture_artifact': {'path': path, 'sha256': hashlib.sha256(capture).hexdigest()}}
    (root/SCOPE['KEY']).parent.mkdir(parents=True, exist_ok=True)
    (root/SCOPE['KEY']).write_text(json.dumps(receipt), encoding='utf-8')
    commit(git, 'Retain exact invented release')
    return receipt


def repository(root, snapshot=True):
    source = root/SCOPE['WORKER_PATH']/'src'; source.mkdir(parents=True)
    (source/'portfolio-publication.js').write_text('export const synthetic = true;\n', encoding='utf-8')
    if snapshot:
        (source/'portfolio-snapshot.js').write_text('export const syntheticSnapshot = true;\n', encoding='utf-8')
    def git(*args): return subprocess.check_output(['git', *args], cwd=root, stderr=subprocess.DEVNULL)
    git('init'); git('config','core.autocrlf','false')
    release=commit(git, 'Invented complete source'); retain(root,git,release)
    return git, release


def test_identical_code_redeployment_pins_its_new_exact_release_commit():
    with tempfile.TemporaryDirectory() as directory:
        root=Path(directory);git,first=repository(root)
        (root/'test-only.txt').write_text('Complete invented test-only change\n',encoding='utf-8')
        release=commit(git,'Test-only redeployment');receipt=retain(root,git,release)
        assert first!=release
        for function in SCOPE['FUNCTIONS']:
            expected=SCOPE['source_identity'](root,function)
            assert expected['commit']==release
            assert SCOPE['validate'](receipt,expected,root,function)['status']=='exact_prerequisite_matched'
            old=copy.deepcopy(receipt);old['commit']=first
            refuses(lambda:SCOPE['validate'](old,expected,root,function))


def test_release_identity_rejects_missing_dirty_or_unrelated_receipt():
    with tempfile.TemporaryDirectory() as directory:
        root=Path(directory);git,_=repository(root);path=root/SCOPE['KEY'];original=path.read_bytes()
        path.unlink();refuses(lambda:SCOPE['source_identity'](root))
        path.write_bytes(original+b' ');refuses(lambda:SCOPE['source_identity'](root))
        receipt=json.loads(original);receipt['commit']='f'*40;path.write_text(json.dumps(receipt),encoding='utf-8')
        commit(git,'Unrelated release claim');refuses(lambda:SCOPE['source_identity'](root))


def test_release_identity_rejects_inventory_and_historical_source_mismatch():
    for mode in ('inventory','source','claimed_identity'):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);git,release=repository(root);source=root/SCOPE['WORKER_PATH']/'src'
            if mode=='inventory':(source/'another.js').write_text('export const another = true;\n',encoding='utf-8')
            else:(source/'portfolio-publication.js').write_text('export const changed = true;\n',encoding='utf-8')
            commit(git,'Changed current build inputs')
            if mode=='claimed_identity':retain(root,git,release)  # Receipt claims current hashes at an older, different tree.
            refuses(lambda:SCOPE['source_identity'](root))


def test_release_identity_rejects_modified_capture_even_with_matching_local_receipt():
    with tempfile.TemporaryDirectory() as directory:
        root=Path(directory);git,_=repository(root);path=root/SCOPE['KEY'];receipt=json.loads(path.read_bytes())
        capture=root/receipt['capture_artifact']['path'];capture.write_bytes(b'{"different_complete_capture":true}\n')
        receipt['capture_artifact']['sha256']=hashlib.sha256(capture.read_bytes()).hexdigest()
        path.write_text(json.dumps(receipt),encoding='utf-8')
        # Both local hashes agree, but neither changed evidence object is the checked-in proof.
        refuses(lambda:SCOPE['source_identity'](root))


if __name__ == '__main__':
    tests = [v for k, v in list(globals().items()) if k.startswith('test_') and callable(v)]
    for test in tests: test()
    print(f'Worker prerequisite tests: {len(tests)} passed')
