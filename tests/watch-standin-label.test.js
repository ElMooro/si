// A watchlist row read from something else (closest stand-in, a fund that holds the index, the index without dividends) says so on the row
// itself in every view, not only on hover (Dec 28, accuracy matters most to him).
const test = require('node:test'), assert = require('node:assert'), fs = require('fs'), path = require('path');
const js = fs.readFileSync(path.join(__dirname, '..', 'jh-barometers.js'), 'utf8'), html = fs.readFileSync(path.join(__dirname, '..', 'barometers.html'), 'utf8');
test('one helper names the three kinds of stand-in', () => {
  assert.match(js, /function si\(r\) \{ return r && !r\.spx && \/\^\(near\|fund\|px\)\$\/\.test\(r\.how/);
});
test('cards, table, tiles, chips and the heat ribbon all show it', () => {
  assert.match(js, /extra: \(si\(r\) \? '<small class="si"/);
  assert.match(js, /' class="si"' : ''\) \+ '>' \+ esc\(\(si\(r\) \? '\\u2248 ' : ''\) \+ by\(r\)\)/);
  assert.ok((js.match(/siMark\(r\)/g) || []).length >= 3);
  assert.match(js, /\\u2248 marks a stand-in/);
  assert.match(html, /\.gob \.fn \.si\{/);
});
