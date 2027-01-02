const esc = s => s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
function inline(s) {
  const keep = [];
  const hold = h => { keep.push(h); return '\u0001' + (keep.length - 1) + '\u0002'; };
  s = s.replace(/`([^`]+)`/g, (_, c) => hold('<code>' + esc(c) + '</code>'));
  s = s.replace(/\[([^\[\]]*)\]\(((?:[^()]|\([^()]*\))*)\)/g, (_, t, a) => {
    a = a.trim();
    if (/^javascript:/i.test(a)) return t;
    return hold('<a href="' + esc(a).replace(/"/g, '&quot;') + '">') + t + hold('</a>');
  });
  s = esc(s);
  s = s.replace(/\*\*(?=\S)((?:[^*]|\*(?!\*)(?=\S)[^*]+\*)+?)\*\*(?!\*)/g, '<strong>$1</strong>');
  s = s.replace(/\*(?=[^\s*])([^*]*[^\s*])\*/g, '<em>$1</em>');
  while (/\u0001/.test(s)) s = s.replace(/\u0001(\d+)\u0002/g, (_, i) => keep[i]);
  return s;
}
const ITEM = /^(\s*)(-|\d+\.) +(.*)$/;
function list(L, i) {
  const base = ITEM.exec(L[i])[1].length, tag = ITEM.exec(L[i])[2] === '-' ? 'ul' : 'ol';
  let h = '<' + tag + '>';
  while (i < L.length) {
    const m = ITEM.exec(L[i]);
    if (!m || m[1].length !== base || (m[2] === '-' ? 'ul' : 'ol') !== tag) break;
    h += '<li>' + inline(m[3]);
    i++;
    let blank = i;
    while (blank < L.length && !L[blank].trim()) blank++;
    let n = L[blank] && ITEM.exec(L[blank]);
    if (n && n[1].length > base) { const [x, j] = list(L, blank); h += x; i = j; blank = i; while (blank < L.length && !L[blank].trim()) blank++; n = L[blank] && ITEM.exec(L[blank]); }
    h += '</li>';
    if (n && n[1].length >= base && blank > i && (n[2] === '-' ? 'ul' : 'ol') === tag && n[1].length === base) i = blank;
  }
  return [h + '</' + tag + '>', i];
}
function blocks(L) {
  let h = '', i = 0;
  const special = s => /^#{1,6} /.test(s) || /^```/.test(s) || /^>/.test(s) || /^---+\s*$/.test(s) || ITEM.test(s);
  while (i < L.length) {
    const s = L[i]; let m;
    if (!s.trim()) { i++; continue; }
    if ((m = /^```\s*(\S*)/.exec(s))) { const b = []; i++; while (i < L.length && !/^```\s*$/.test(L[i])) b.push(L[i++]); i++; h += '<pre><code' + (m[1] ? ' class="language-' + esc(m[1]) + '"' : '') + '>' + esc(b.join('\n')) + '</code></pre>\n'; continue; }
    if ((m = /^(#{1,6}) +(.*?)\s*$/.exec(s))) { h += `<h${m[1].length}>${inline(m[2])}</h${m[1].length}>\n`; i++; continue; }
    if (/^---+\s*$/.test(s)) { h += '<hr>\n'; i++; continue; }
    if (/^>/.test(s)) { const b = []; while (i < L.length && /^>/.test(L[i])) b.push(L[i++].replace(/^> ?/, '')); h += '<blockquote>' + blocks(b) + '</blockquote>\n'; continue; }
    if (ITEM.test(s)) { const [x, j] = list(L, i); h += x + '\n'; i = j; continue; }
    const p = []; while (i < L.length && L[i].trim() && (!p.length || !special(L[i]))) p.push(L[i++].trim());
    h += '<p>' + inline(p.join(' ')) + '</p>\n';
  }
  return h;
}
process.stdout.write(blocks(require('fs').readFileSync(0, 'utf8').replace(/\r\n/g, '\n').split('\n')));
