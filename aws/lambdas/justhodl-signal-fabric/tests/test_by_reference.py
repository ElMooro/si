"""Fabric 2.3 - a source is carried by reference, not by copy (2026-12-03).

Until 2.2 every source document was embedded whole in both published documents, so the fabric's size followed its
sources'; on 2026-12-02 one output passed the 16 MiB bound and the engine published nothing at all. These tests hold
the repair: no whole copy, an exact reference to what was read, every row occurrence kept, the readers' fields
unchanged, and a document that grows with its rows - not with whatever else its sources carry."""
from pathlib import Path
import contextlib
import hashlib
import io
import json
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[4]
sys.path[:0] = [str(ROOT / 'aws/shared'), str(ROOT / 'aws/shared/tests')]
from ciss_vintage_test_support import load  # noqa: E402

DAY = __import__('datetime').datetime(2026, 12, 1, tzinfo=__import__('datetime').timezone.utc)


class Storage:
    def __init__(self, objects, versions=True):
        self.objects, self.writes, self.raw, self.versions = dict(objects), {}, {}, versions

    def get_object(self, **kw):
        value = self.objects.get(kw['Key'], {})
        raw = value if isinstance(value, bytes) else json.dumps(value).encode('utf-8')
        self.raw[kw['Key']] = raw
        out = {'Body': io.BytesIO(raw), 'ContentLength': len(raw), 'LastModified': DAY}
        if self.versions:
            out['VersionId'] = 'v-' + hashlib.sha256(raw).hexdigest()[:8]
        return out

    def put_object(self, **kw):
        self.writes[kw['Key']] = kw['Body']


def run(objects, **kw):
    m, db, log = load('justhodl-signal-fabric'), Storage(objects, **kw), io.StringIO()
    with patch.object(m, 's3', db), contextlib.redirect_stdout(log):
        m.lambda_handler({}, None)
    return m, db, log.getvalue()


def sources(pad=0):
    """Invented sources. `pad` bytes of material that is NOT a row of any declared collection ride in each."""
    filler = 'x' * pad
    return {
        'data/trend-reversal.json': {'generated_at': '2026-12-01T00:00:00Z', 'version': '9', 'note': filler,
                                     'rows': [{'ticker': 'QAONLY', 'reversal_score': 30, 'direction': 'BOTTOM_FORMING'},
                                              {'ticker': 'QBONLY', 'reversal_score': 40, 'direction': 'TOP_FORMING'}]},
        'data/opportunities.json': {'generated_at': '2026-12-01T00:00:00Z', 'rows': [{'ticker': 'QAONLY', 'score': 80}],
                                    'history': [filler]},
        'data/short-interest.json': {'generated_at': '2026-11-28T00:00:00Z', 'n': 2, 'rows': [{'ticker': 'QAONLY', 'si': 1}],
                                     'everything_else': filler},
        'data/compound-signals.json': {'generated_at': '2026-12-01T00:00:00Z', 'compound': [{'symbol': 'QAONLY', 'desk_score': 3}],
                                       'audit': filler},
    }


class ByReference(unittest.TestCase):
    def test_no_whole_copy_of_a_source_is_published_and_the_reference_names_the_bytes_read(self):
        m, db, _ = run(sources())
        for key in ('data/signal-fabric.json', 'data/feature-bus.json'):
            doc = json.loads(db.writes[key])
            self.assertEqual(doc['source_packets'], 'by_reference')
            contexts = dict(doc['source_context'], short=doc['short_interest_context'], compound=doc['compound_context'])
            for name, context in contexts.items():
                self.assertNotIn('packet', context, name)
                self.assertEqual(context['packet_retention'], 'by_reference', name)
            for name, source in (('trend-reversal', 'data/trend-reversal.json'), ('opportunities', 'data/opportunities.json')):
                ref, raw = doc['source_context'][name]['packet_ref'], db.raw[source]
                self.assertEqual(ref, {'source': source, 'status': 'received', 'bytes': len(raw),
                                       'sha256': hashlib.sha256(raw).hexdigest(),
                                       'version_id': 'v-' + hashlib.sha256(raw).hexdigest()[:8],
                                       'last_modified': DAY.isoformat()})
            short = doc['short_interest_context']
            self.assertEqual(short['packet_ref']['sha256'], hashlib.sha256(db.raw['data/short-interest.json']).hexdigest())
            self.assertEqual(short['packet_scalars'], {'generated_at': '2026-11-28T00:00:00Z', 'n': 2, 'everything_else': ''})
            self.assertIs(short['current_vote_eligible'], False)
            compound = doc['compound_context']
            self.assertEqual(compound['packet_ref']['sha256'], hashlib.sha256(db.raw['data/compound-signals.json']).hexdigest())
            self.assertEqual(compound['occurrences'][0]['record'], {'symbol': 'QAONLY', 'desk_score': 3})
        self.assertEqual(json.loads(db.writes['data/feature-bus.json'])['tickers']['QAONLY']['compound_context_pointers'], ['/compound/0'])

    def test_every_row_occurrence_and_every_field_a_reader_uses_is_still_there(self):
        m, db, _ = run(sources())
        fab, bus = json.loads(db.writes['data/signal-fabric.json']), json.loads(db.writes['data/feature-bus.json'])
        self.assertEqual(fab['version'], m.VERSION)
        rows = sources()['data/trend-reversal.json']['rows']
        self.assertEqual([o['record'] for o in fab['source_context']['trend-reversal']['occurrences']], rows)
        self.assertEqual(fab['source_context']['trend-reversal']['packet_scalars'],
                         {'generated_at': '2026-12-01T00:00:00Z', 'version': '9', 'note': ''})
        # tiingo-news, shadow-lab, methodology-scout: fab['tickers'] is a list of rows with ticker + engines[].kind
        self.assertEqual(sorted(t['ticker'] for t in fab['tickers']), ['QAONLY', 'QBONLY'])
        self.assertTrue(all(e.get('kind') for t in fab['tickers'] for e in t['engines']))
        self.assertEqual(sorted(fab['by_ticker']), ['QAONLY', 'QBONLY'])
        # best-setups, methodology-scout: bus['tickers'] is a dict of per-ticker context rows
        self.assertEqual(sorted(bus['tickers']), ['QAONLY', 'QBONLY'])
        for field in ('fabric_score', 'net_direction', 'agreement_pct', 'n_engines', 'conflict', 'reversal', 'research_evidence'):
            self.assertIn(field, bus['tickers']['QAONLY'])
        self.assertEqual(bus['tickers']['QAONLY']['n_engines'], 2)
        for doc in (fab, bus):
            for flag in ('calls_eligible', 'sizing_eligible', 'forecast_qualified', 'current_vote_eligible', 'source_freshness_qualified'):
                self.assertIs(doc[flag], False)
        # the archive is the bus, byte for byte
        archive = [k for k in db.writes if k.startswith('data/archive/feature-bus/')]
        self.assertEqual(len(archive), 1); self.assertEqual(db.writes[archive[0]], db.writes['data/feature-bus.json'])

    def test_the_documents_no_longer_grow_with_what_else_their_sources_carry(self):
        _, small, _ = run(sources())
        _, large, log = run(sources(pad=3_000_000))          # 12 MB of non-row material across four sources
        for key in ('data/signal-fabric.json', 'data/feature-bus.json'):
            self.assertLess(len(large.writes[key]) - len(small.writes[key]), 2_000, key)
            self.assertLess(len(large.writes[key]), 64_000, key)
        line = json.loads([x for x in log.splitlines() if x.startswith('{')][-1])
        self.assertEqual(line['bytes']['data/signal-fabric.json'], len(large.writes['data/signal-fabric.json']))
        self.assertLess(line['share_of_bound'], 0.01)

    def test_the_label_of_a_reference_is_short_scalars_only(self):
        m = load('justhodl-signal-fabric')
        packet = {'generated_at': 'T', 'n': 3, 'ok': True, 'none': None, 'rows': [1], 'meta': {'a': 1}, 'essay': 'y' * 257, 'edge': 'z' * 256}
        self.assertEqual(m.packet_scalars(packet), {'edge': 'z' * 256, 'generated_at': 'T', 'n': 3, 'none': None, 'ok': True})
        self.assertEqual(len(m.packet_scalars({'f%03d' % i: i for i in range(500)})), 64)
        for value in (None, [], 'text', 7):
            self.assertIsNone(m.packet_scalars(value))

    def test_a_document_past_the_bound_still_publishes_nothing_and_says_how_large_it_was(self):
        m, db, log = load('justhodl-signal-fabric'), Storage(sources()), io.StringIO()
        with patch.object(m, 's3', db), patch.object(m, 'MAX_BYTES', 4_000), contextlib.redirect_stdout(log):
            with self.assertRaises(ValueError):
                m.lambda_handler({}, None)
        self.assertEqual(db.writes, {})
        line = json.loads(log.getvalue().splitlines()[-1])
        self.assertEqual((line['ok'], line['refused'], line['bound']), (False, 'output_exceeds_bound', 4_000))
        self.assertGreater(max(line['bytes'].values()), 4_000)

    def test_a_source_that_could_not_be_read_is_named_as_such_and_an_unversioned_read_has_no_version(self):
        _, db, _ = run({k: v for k, v in sources().items() if k != 'data/opportunities.json'} | {'data/opportunities.json': b'{"rows":[NaN]}'}, versions=False)
        fab = json.loads(db.writes['data/signal-fabric.json'])
        missing = fab['source_context']['opportunities']
        self.assertEqual(missing['status'], 'packet_unavailable')
        self.assertEqual(missing['packet_ref'], {'source': 'data/opportunities.json', 'status': 'receipt_unavailable'})
        self.assertIsNone(missing['packet_scalars'])
        self.assertIsNone(fab['source_context']['trend-reversal']['packet_ref']['version_id'])

    def test_a_warning_is_logged_before_the_bound_is_reached(self):
        m, db, log = load('justhodl-signal-fabric'), Storage(sources()), io.StringIO()
        with patch.object(m, 's3', db), contextlib.redirect_stdout(log):
            m.lambda_handler({}, None)
        size = max(len(v) for v in db.writes.values())
        self.assertNotIn('WARN', log.getvalue())
        db2, log2 = Storage(sources()), io.StringIO()
        with patch.object(m, 's3', db2), patch.object(m, 'MAX_BYTES', int(size / 0.8)), contextlib.redirect_stdout(log2):
            m.lambda_handler({}, None)
        self.assertIn('WARN signal-fabric: largest document at 80% of the', log2.getvalue())
        self.assertEqual(len(db2.writes), 4)


if __name__ == '__main__':
    unittest.main(verbosity=2)
