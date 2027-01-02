from pathlib import Path
import hashlib,json,sys,unittest
R=Path(__file__).resolve().parents[1];sys.path.insert(0,str(R/'tests'))
from copp_gate_preservation import without
class Preservation(unittest.TestCase):
 def test_whole_predecessors_and_exact_changes_preserved(self):
  spec=json.loads((R/'tests/fixtures/squeeze-research/preservation.json').read_bytes())
  for path,item in spec['files'].items():
   raw=(R/item['predecessor']).read_bytes();self.assertEqual(len(raw),item['bytes']);self.assertEqual(hashlib.sha256(raw).hexdigest(),item['sha256'])
   text=raw.decode('utf-8')
   for a,b in item['edits']:self.assertEqual(text.count(a),1,path);text=text.replace(a,b)
   # 2026-12-07: changes made to a file after this record (see later_edits_note in the fixture) are recorded one by one, each found exactly once.
   # `edits` stays the reviewed research change alone: the site's own preservation chain reads it after taking its later layers off.
   reviewed=text
   for a,b in item.get('later_edits',[]):self.assertEqual(text.count(a),1,path);text=text.replace(a,b)
   self.assertEqual(item['prefix']+text+item['suffix'],without((R/path).read_text(encoding='utf-8')),path)
   if path.endswith('/config.json'):
    old=json.loads(raw);current=json.loads(text);old.pop('description');current.pop('description')
    # a move of the schedule's minute is a recorded change (the live schedule runs at minute 32): found exactly once; nothing else may differ
    for a,b in item.get('schedule_changes',[]):
     flat=json.dumps(old,sort_keys=True);self.assertEqual(flat.count(a),1,path);old=json.loads(flat.replace(a,b))
    self.assertEqual(old,current);self.assertEqual(json.loads(reviewed).get('timeout'),current.get('timeout'))
if __name__=='__main__':unittest.main()
