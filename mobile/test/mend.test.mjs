import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { mender } from '../ui/src/lib/mend.js';

test('a phone the site no longer knows asks once with the sign-in it holds, and nobody else does', async () => {
  let t = 0, own = true, status = 200, tok = 'T'; const asked = [];
  const mend = mender({ owns: () => own, token: async () => tok, session: async (x) => { asked.push(x); return { status }; }, now: () => t });
  assert.deepEqual(await Promise.all([mend(), mend(), mend()]), [true, true, true]); assert.deepEqual(asked, ['T'], 'many reads, one question');
  assert.equal(await mend(), false, 'not again within the minute'); assert.equal(asked.length, 1);
  t = 61000; status = 403; assert.equal(await mend(), false);
  t = 122000; tok = ''; assert.equal(await mend(), false); assert.equal(asked.length, 2, 'no sign-in held: nothing is asked');
  t = 200000; tok = 'T'; own = false; assert.equal(await mend(), false); assert.equal(asked.length, 2, 'a guest never');
  t = 300000; own = true; const broken = mender({ owns: () => true, token: async () => { throw new Error('down'); }, session: async () => ({ status: 200 }) });
  assert.equal(await broken(), false);
});
test('the reads use it', () => {
  const src = (f) => fs.readFileSync(new URL('../ui/src/lib/' + f, import.meta.url), 'utf8');
  assert.match(src('net.js'), /r\.status === 401 && !once && await mend\(\)/);
  assert.match(src('auth.js'), /export const mend = mender\(/);
});
