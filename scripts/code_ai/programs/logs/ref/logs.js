const fs = require('fs'), rl = require('readline');
const RE = /^(\S+) \S+ \S+ \[(\d\d)\/(\w{3})\/(\d{4}):(\d\d):(\d\d):(\d\d) ([+-])(\d\d)(\d\d)\] "(\S+) (\S+)[^"]*" (\d{3}) (\d+|-)(?: .*)?$/;
const MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
let requests = 0, bytes = 0, bad = 0;
const who = new Set(), status = {}, paths = new Map(), hours = new Map();
function line(s) {
  if (!s.trim()) return;
  const m = RE.exec(s), mon = m ? MON.indexOf(m[3]) : -1;
  if (!m || mon < 0) { bad++; return; }
  requests++; who.add(m[1]); if (m[14] !== '-') bytes += Number(m[14]);
  const c = m[13][0] + 'xx'; status[c] = (status[c] || 0) + 1;
  const p = m[12].split('?')[0], q = paths.get(p) || { path: p, hits: 0, errors: 0 };
  q.hits++; if (Number(m[13]) >= 400) q.errors++; paths.set(p, q);
  const off = (m[8] === '-' ? -1 : 1) * (Number(m[9]) * 60 + Number(m[10]));
  const h = new Date(Date.UTC(+m[4], mon, +m[2], +m[5], +m[6] - off, +m[7])).toISOString().slice(0, 13);
  hours.set(h, (hours.get(h) || 0) + 1);
}
(async () => {
  for (const f of process.argv.slice(2)) {
    if (f !== '-' && !(fs.existsSync(f) && fs.statSync(f).isFile())) { console.error('can not open ' + f); process.exit(2); }
    for await (const s of rl.createInterface({ input: f === '-' ? process.stdin : fs.createReadStream(f), crlfDelay: Infinity })) line(s);
  }
  const H = [...hours].sort((a, b) => a[0] < b[0] ? -1 : 1);
  let busy = null, slow = null;
  H.forEach((h, i) => { if (!busy || h[1] > busy[1]) busy = h; if (!slow && i && h[1] * 2 < H[i - 1][1]) slow = h[0]; });
  const top = [...paths.values()].sort((a, b) => b.hits - a.hits || (a.path < b.path ? -1 : 1)).slice(0, 10);
  console.log(JSON.stringify({ requests, bytes, visitors: who.size, bad_lines: bad, status: Object.fromEntries(Object.entries(status).sort()), paths: top, busiest_hour: busy && busy[0], slowdown: slow }));
})();
