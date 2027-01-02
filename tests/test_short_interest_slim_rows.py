from pathlib import Path
import json,sys,unittest
R=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(R/'aws/shared'),str(R/'tests')]
import short_interest_tickers as t
from test_short_interest_ticker_identity import record,shards

class SlimRows(unittest.TestCase):
 def test_rows_do_not_repeat_the_artifact_source(self):
  rows=t.build_tickers_projection(shards(record()))['by_ticker']
  self.assertTrue(rows)
  for row in rows.values():self.assertNotIn('source',row)
  art=t.build_artifact(rows,'2026-11-30','2026-12-17T00:00:00+00:00')
  self.assertEqual(art['source'],t.SOURCE)
 def test_layer_is_the_last_reviewed_edit(self):
  slim=json.loads((R/'tests/fixtures/short-interest-slim-rows/edits.json').read_bytes())
  m=json.loads((R/'tests/fixtures/short-interest-ticker-projection/preservation.json').read_bytes())
  self.assertEqual(m['files'][slim['target']]['edits'][-len(slim['edits']):],slim['edits'])
if __name__=='__main__':unittest.main()
