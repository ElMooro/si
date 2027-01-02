/* jh-onchain-live.js 1.0.1 - live on-chain desk from Coin Metrics' free community data (already banked daily by
   justhodl-coinmetrics under data/warm/coinmetrics/a/<coin>.json.gz, history from 2009/2010).
   Draws: today's read (MVRV and its rank in its own record, realized price, active addresses, transactions,
   hash rate, coins on exchanges, net exchange flow), price vs realized price since 2010 with any measure under it
   (level or change on a year), what MVRV zones led to over the next 3 and 12 months (both halves of the record),
   a year-by-year grid, and a board of the largest coins (Bitcoin first).
   Licence: Coin Metrics community data, CC BY-NC 4.0; credited under every block. */
(function () {
  'use strict';
  var W = typeof window !== 'undefined' ? window : {};
  var S3 = 'https://justhodl-dashboard-live.s3.amazonaws.com/';
  var BANK = 'data/warm/coinmetrics/a/';
  var LINK = 'https://coinmetrics.io/community-network-data/';
  var DAY = 86400000;
  // MVRV zones (market value over realized value); edges picked once from the usual reading, not fitted
  var ZONES = [
    { id: 'deep', lo: -Infinity, hi: 0.8, name: 'Deep value (below 0.8)' },
    { id: 'under', lo: 0.8, hi: 1, name: 'Below realized (0.8 to 1)' },
    { id: 'fair', lo: 1, hi: 1.5, name: 'Near realized (1 to 1.5)' },
    { id: 'mid', lo: 1.5, hi: 2.5, name: 'Middle (1.5 to 2.5)' },
    { id: 'rich', lo: 2.5, hi: 3.5, name: 'Rich (2.5 to 3.5)' },
    { id: 'hot', lo: 3.5, hi: Infinity, name: 'Overheated (above 3.5)' }
  ];
  var MEASURES = [
    { id: 'mvrv', name: 'MVRV', unit: 'x', pct: false, lines: [1, 3.5] },
    { id: 'pvr', name: 'Price vs realized price', unit: '%', pct: false, lines: [0] },
    { id: 'adr', name: 'Active addresses (30-day average)', unit: '', pct: true },
    { id: 'tx', name: 'Transactions (30-day average)', unit: '', pct: true },
    { id: 'hash', name: 'Hash rate (30-day average)', unit: '', pct: true },
    { id: 'exsh', name: 'Coins held on exchanges, % of supply', unit: '%', pct: false },
    { id: 'flow', name: 'Net flow into exchanges, 30 days (coins)', unit: '', pct: false, lines: [0] },
    { id: 'fees', name: 'Fees paid (30-day average, coins)', unit: '', pct: true }
  ];

  function fin(v) { return typeof v === 'number' && isFinite(v); }
  function ymd(t) { return new Date(t).toISOString().slice(0, 10); }
  function tms(d) { return Date.parse(d + 'T00:00:00Z'); }

  // ---------- pure calculations (exported for tests) ----------
  // bank {"m": {metric: [[date, value], ...]}} -> {dates:[...], col:{metric:[...aligned values or null]}}
  function align(bank) {
    var m = (bank && bank.m) || {}, set = {}, keys = Object.keys(m);
    keys.forEach(function (k) { (m[k] || []).forEach(function (r) { if (r && r[0]) set[String(r[0]).slice(0, 10)] = 1; }); });
    var dates = Object.keys(set).sort(), at = {}, col = {};
    dates.forEach(function (d, i) { at[d] = i; });
    keys.forEach(function (k) {
      var a = new Array(dates.length);
      for (var i = 0; i < a.length; i++) a[i] = null;
      (m[k] || []).forEach(function (r) { var v = +r[1]; if (r && r[0] && r[1] != null && fin(v)) a[at[String(r[0]).slice(0, 10)]] = v; });
      col[k] = a;
    });
    return { dates: dates, col: col, asset: String((bank && bank.asset) || '').toLowerCase() };
  }
  function avg(a, i, n) {
    if (!fin(a[i])) return null;
    var s = 0, c = 0;
    for (var j = Math.max(0, i - n + 1); j <= i; j++) if (fin(a[j])) { s += a[j]; c++; }
    return c >= Math.ceil(n * 0.6) ? s / c : null;
  }
  function sum(a, i, n) {
    if (!fin(a[i])) return null;
    var s = 0, c = 0;
    for (var j = Math.max(0, i - n + 1); j <= i; j++) if (fin(a[j])) { s += a[j]; c++; }
    return c >= Math.ceil(n * 0.6) ? s * n / c : null;
  }
  var POW = ['btc', 'ltc', 'doge', 'bch', 'bsv', 'zec', 'etc', 'xmr', 'dash', 'kas', 'rvn', 'dgb'];
  // derived daily series used everywhere
  function derive(al) {
    var c = al.col, n = al.dates.length, out = { dates: al.dates, price: [], mvrv: [], real: [], pvr: [], adr: [], tx: [], hash: [], exsh: [], flow: [], fees: [], supply: [] };
    // hash rate only means something for coins still secured by mining (Ethereum left mining in Sep 2022)
    var powCoin = !al.asset || POW.indexOf(al.asset) >= 0;
    var px = c.PriceUSD || [], mv = c.CapMVRVCur || [], sup = c.SplyCur || [], exs = c.SplyExNtv || [],
      fin_ = c.FlowInExNtv || [], fout = c.FlowOutExNtv || [], net = [];
    for (var i = 0; i < n; i++) net.push(fin(fin_[i]) && fin(fout[i]) ? fin_[i] - fout[i] : null);
    for (i = 0; i < n; i++) {
      var p = fin(px[i]) ? px[i] : null, m = fin(mv[i]) && mv[i] > 0 ? mv[i] : null;
      out.price.push(p);
      out.mvrv.push(m);
      var r = p != null && m != null ? p / m : null;
      out.real.push(r);
      out.pvr.push(r ? (p / r - 1) * 100 : null);
      out.adr.push(c.AdrActCnt ? avg(c.AdrActCnt, i, 30) : null);
      out.tx.push(c.TxCnt ? avg(c.TxCnt, i, 30) : null);
      out.hash.push(c.HashRate && powCoin ? avg(c.HashRate, i, 30) : null);
      out.exsh.push(fin(exs[i]) && fin(sup[i]) && sup[i] > 0 ? exs[i] / sup[i] * 100 : null);
      out.flow.push(c.FlowInExNtv ? sum(net, i, 30) : null);
      out.fees.push(c.FeeTotNtv ? avg(c.FeeTotNtv, i, 30) : null);
      out.supply.push(fin(sup[i]) ? sup[i] : null);
    }
    return out;
  }
  function lastIdx(a) { for (var i = a.length - 1; i >= 0; i--) if (fin(a[i])) return i; return -1; }
  // value a year (365 days) before index i, matched by date within 4 days
  function yearAgo(dv, a, i) {
    var t = tms(dv.dates[i]) - 365 * DAY, best = -1, bd = Infinity;
    for (var j = i; j >= 0; j--) {
      var dt = Math.abs(tms(dv.dates[j]) - t);
      if (dt < bd && fin(a[j])) { bd = dt; best = j; }
      if (tms(dv.dates[j]) < t - 5 * DAY) break;
    }
    return best >= 0 && bd <= 4 * DAY ? a[best] : null;
  }
  // share of past readings (up to and including i) at or below the value at i, 0-100
  function rankInRecord(a, i) {
    var v = a[i], c = 0, le = 0;
    if (!fin(v)) return null;
    for (var j = 0; j <= i; j++) if (fin(a[j])) { c++; if (a[j] <= v) le++; }
    return c >= 365 ? Math.round(le / c * 100) : null;
  }
  function zoneOf(m) {
    if (!fin(m)) return null;
    for (var i = 0; i < ZONES.length; i++) if (m >= ZONES[i].lo && m < ZONES[i].hi) return ZONES[i];
    return null;
  }
  function summary(dv) {
    var i = lastIdx(dv.price), s = { date: i >= 0 ? dv.dates[i] : null };
    if (i < 0) return s;
    s.price = dv.price[i];
    var y = yearAgo(dv, dv.price, i);
    s.price_1y = y ? (s.price / y - 1) * 100 : null;
    var im = lastIdx(dv.mvrv);
    if (im >= 0) {
      s.mvrv = dv.mvrv[im]; s.mvrv_rank = rankInRecord(dv.mvrv, im); s.zone = zoneOf(s.mvrv);
      s.real = dv.real[im]; s.pvr = dv.pvr[im];
      var my = yearAgo(dv, dv.mvrv, im); s.mvrv_1y = my;
    }
    ['adr', 'tx', 'hash', 'fees'].forEach(function (k) {
      var j = lastIdx(dv[k]);
      if (j < 0) return;
      s[k] = dv[k][j];
      var b = yearAgo(dv, dv[k], j);
      s[k + '_yoy'] = b ? (dv[k][j] / b - 1) * 100 : null;
    });
    var je = lastIdx(dv.exsh);
    if (je >= 0) { s.exsh = dv.exsh[je]; var eb = yearAgo(dv, dv.exsh, je); s.exsh_1y = eb != null ? dv.exsh[je] - eb : null; s.exsh_rank = rankInRecord(dv.exsh, je); }
    var jf = lastIdx(dv.flow);
    if (jf >= 0) {
      s.flow = dv.flow[jf];
      var sp = dv.supply[jf];
      s.flow_pct = fin(sp) && sp > 0 ? dv.flow[jf] / sp * 100 : null;
      s.flow_rank = rankInRecord(dv.flow, jf);
    }
    return s;
  }
  function median(a) {
    if (!a.length) return null;
    var b = a.slice().sort(function (x, y) { return x - y; }), h = b.length >> 1;
    return b.length % 2 ? b[h] : (b[h - 1] + b[h]) / 2;
  }
  // forward price change after days spent in each MVRV zone; split at `split` (YYYY-MM-DD) to show both halves
  function zoneStudy(dv, split) {
    split = split || '2018-01-01';
    var n = dv.dates.length, t = dv.dates.map(tms), out = {};
    ZONES.forEach(function (z) { out[z.id] = { all: { f90: [], f365: [] }, early: { f365: [] }, late: { f365: [] } }; });
    var j90 = 0, j365 = 0;
    for (var i = 0; i < n; i++) {
      var z = zoneOf(dv.mvrv[i]), p = dv.price[i];
      if (!z || !fin(p)) continue;
      while (j90 < n && t[j90] < t[i] + 90 * DAY) j90++;
      while (j365 < n && t[j365] < t[i] + 365 * DAY) j365++;
      if (j90 < n && fin(dv.price[j90]) && t[j90] - t[i] <= 94 * DAY) out[z.id].all.f90.push((dv.price[j90] / p - 1) * 100);
      if (j365 < n && fin(dv.price[j365]) && t[j365] - t[i] <= 369 * DAY) {
        var f = (dv.price[j365] / p - 1) * 100;
        out[z.id].all.f365.push(f);
        out[z.id][dv.dates[i] < split ? 'early' : 'late'].f365.push(f);
      }
    }
    return ZONES.map(function (z) {
      var o = out[z.id], a = o.all.f365;
      return {
        id: z.id, name: z.name, days: a.length,
        med90: median(o.all.f90), med365: median(a),
        up365: a.length ? Math.round(a.filter(function (x) { return x > 0; }).length / a.length * 100) : null,
        worst365: a.length ? Math.min.apply(null, a) : null,
        early: { days: o.early.f365.length, med365: median(o.early.f365) },
        late: { days: o.late.f365.length, med365: median(o.late.f365) }
      };
    });
  }
  // one row per calendar year: price change, MVRV at year end, active addresses / hash rate / transactions change,
  // exchange share change (points)
  function years(dv) {
    var byY = {}, keys = [];
    dv.dates.forEach(function (d, i) { var y = d.slice(0, 4); if (!(y in byY)) { byY[y] = { first: i, last: i }; keys.push(y); } byY[y].last = i; });
    var rows = [];
    function pick(a, from, to, last) {
      if (last) { for (var i = to; i >= from; i--) if (fin(a[i])) return a[i]; }
      else { for (i = from; i <= to; i++) if (fin(a[i])) return a[i]; }
      return null;
    }
    keys.forEach(function (y, k) {
      var r = byY[y], prev = k ? byY[keys[k - 1]] : null;
      var row = { year: y, partial: false };
      function chg(a, pts) {
        var end = pick(a, r.first, r.last, true), base = prev ? pick(a, prev.first, prev.last, true) : null;
        if (!fin(end) || !fin(base)) return null;
        return pts ? end - base : (base > 0 ? (end / base - 1) * 100 : null);
      }
      row.price = chg(dv.price);
      row.mvrv = pick(dv.mvrv, r.first, r.last, true);
      row.adr = chg(dv.adr);
      row.tx = chg(dv.tx);
      row.hash = chg(dv.hash);
      row.exsh = chg(dv.exsh, true);
      if (k === keys.length - 1) row.partial = dv.dates[r.last].slice(5) < '12-28';
      if (fin(row.price) || fin(row.mvrv)) rows.push(row);
    });
    return rows;
  }
  // last value of each month -> [[YYYY-MM-DD, v], ...]
  function monthly(dates, a) {
    var out = [], lastK = null;
    for (var i = 0; i < dates.length; i++) {
      if (!fin(a[i])) continue;
      var k = dates[i].slice(0, 7);
      if (k === lastK) out[out.length - 1] = [dates[i], a[i]];
      else { out.push([dates[i], a[i]]); lastK = k; }
    }
    return out;
  }
  function yoySeries(p, pct) {
    var at = {}, out = [];
    p.forEach(function (x) { at[x[0].slice(0, 7)] = x[1]; });
    p.forEach(function (x) {
      var k = (+x[0].slice(0, 4) - 1) + x[0].slice(4, 7), b = at[k];
      if (b == null) return;
      if (pct) { if (b > 0) out.push([x[0], (x[1] / b - 1) * 100]); }
      else out.push([x[0], x[1] - b]);
    });
    return out;
  }
  // board row from one coin's bank
  function boardRow(sym, name, bank) {
    var dv = derive(align(bank)), s = summary(dv);
    return { sym: sym, name: name, date: s.date, price: s.price, y1: s.price_1y, mvrv: s.mvrv, rank: s.mvrv_rank,
      zone: s.zone ? s.zone.id : null, pvr: s.pvr, adr_yoy: s.adr_yoy, tx_yoy: s.tx_yoy };
  }

  // ---------- page ----------
  var CSS = [
    '#ocl{--o-bg:#000;--o-card:#0a0d14;--o-line:#1c2433;--o-fg:#e6edf7;--o-fg2:#9aa9bf;--o-fg3:#5c6b82;--o-gr:#39ff14;--o-rd:#ff3355;--o-am:#ffc23a;--o-cy:#33d6ff;--o-btc:#f7931a;margin:4px 0 26px}',
    '#ocl .ocl-top{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin:0 0 10px}',
    '#ocl .ocl-top h2{font-size:15px;margin:0 10px 0 0;color:var(--o-fg)}',
    '#ocl .ocl-sw{display:inline-flex;border:1px solid var(--o-line);border-radius:8px;overflow:hidden;flex-wrap:wrap}',
    '#ocl .ocl-sw button{background:transparent;border:0;color:var(--o-fg2);font:600 11px ui-monospace,SFMono-Regular,Menlo,monospace;padding:6px 11px;cursor:pointer}',
    '#ocl .ocl-sw button.on{background:#13243a;color:var(--o-cy)}',
    '#ocl .ocl-read{background:var(--o-card);border:1px solid var(--o-line);border-radius:12px;padding:12px 14px;margin:0 0 10px;font-size:13.5px;line-height:1.6;color:var(--o-fg)}',
    '#ocl .ocl-tiles{display:grid;grid-template-columns:repeat(auto-fill,minmax(168px,1fr));gap:8px;margin:0 0 12px}',
    '#ocl .ocl-t{background:var(--o-card);border:1px solid var(--o-line);border-radius:10px;padding:9px 11px}',
    '#ocl .ocl-t .k{font-size:10.5px;color:var(--o-fg2);letter-spacing:.3px}',
    '#ocl .ocl-t .v{font:800 19px ui-monospace,SFMono-Regular,Menlo,monospace;margin-top:3px;color:var(--o-fg)}',
    '#ocl .ocl-t .s{font:10.5px ui-monospace,SFMono-Regular,Menlo,monospace;color:var(--o-fg3);margin-top:3px}',
    '#ocl h3{font-size:12px;letter-spacing:1.4px;color:var(--o-cy);margin:18px 0 8px;text-transform:uppercase}',
    '#ocl .ocl-box{background:var(--o-card);border:1px solid var(--o-line);border-radius:12px;padding:10px 12px}',
    '#ocl .ocl-ctl{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin:0 0 6px}',
    '#ocl select{background:#0b1220;color:var(--o-fg);border:1px solid var(--o-line);border-radius:7px;padding:5px 8px;font:12px ui-monospace,SFMono-Regular,Menlo,monospace;max-width:100%}',
    '#ocl canvas{display:block;width:100%}',
    '#ocl .ocl-hov{font:11px ui-monospace,SFMono-Regular,Menlo,monospace;color:var(--o-fg2);min-height:16px;margin-top:4px}',
    '#ocl .ocl-tw{overflow-x:auto}',
    '#ocl table{border-collapse:collapse;width:100%;font:12px ui-monospace,SFMono-Regular,Menlo,monospace}',
    '#ocl th{color:var(--o-fg3);font-weight:600;text-align:right;padding:5px 8px;border-bottom:1px solid var(--o-line);white-space:nowrap}',
    '#ocl th:first-child,#ocl td:first-child{text-align:left;position:sticky;left:0;background:var(--o-card)}',
    '#ocl td{text-align:right;padding:5px 8px;border-bottom:1px solid #121a27;color:var(--o-fg);white-space:nowrap}',
    '#ocl tr.now td{background:#0f2034}',
    '#ocl tr.now td:first-child{background:#0f2034}',
    '#ocl tbody tr[data-c]{cursor:pointer}',
    '#ocl tbody tr[data-c]:hover td{background:#101a2a}',
    '#ocl .g{color:var(--o-gr)}#ocl .r{color:var(--o-rd)}#ocl .a{color:var(--o-am)}#ocl .m{color:var(--o-fg3)}',
    '#ocl .ocl-src{font-size:10.5px;color:var(--o-fg3);margin-top:6px}',
    '#ocl .ocl-src a{color:var(--o-fg2)}',
    '#ocl .ocl-note{font-size:11.5px;color:var(--o-fg2);margin:6px 0 0;line-height:1.5}',
    '@media (max-width:640px){#ocl .ocl-tiles{grid-template-columns:repeat(2,minmax(0,1fr))}#ocl .ocl-t .v{font-size:16px}#ocl table{font-size:11px}#ocl th,#ocl td{padding:4px 6px}}'
  ].join('\n');

  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function fmtN(v, d) {
    if (!fin(v)) return '–';
    var a = Math.abs(v);
    if (a >= 1e12) return (v / 1e12).toFixed(2) + 'T';
    if (a >= 1e9) return (v / 1e9).toFixed(2) + 'B';
    if (a >= 1e6) return (v / 1e6).toFixed(2) + 'M';
    if (a >= 1e4) return Math.round(v).toLocaleString('en-US');
    return v.toFixed(d == null ? 2 : d);
  }
  function fmtP(v, d) { return fin(v) ? (v > 0 ? '+' : '') + v.toFixed(d == null ? 1 : d) + '%' : '–'; }
  function cls(v, flip) { if (!fin(v) || v === 0) return 'm'; return (v > 0) !== !!flip ? 'g' : 'r'; }
  function money(v) { return fin(v) ? '$' + (v >= 100 ? Math.round(v).toLocaleString('en-US') : v.toFixed(v >= 1 ? 2 : 4)) : '–'; }
  function src(d) {
    return '<div class="ocl-src">Source: <a href="' + LINK + '" target="_blank" rel="noopener">Coin Metrics community data</a> (CC BY-NC 4.0)' +
      (d ? ', daily to ' + esc(d) : '') + '.</div>';
  }

  function getBank(coin) {
    return fetch(S3 + BANK + coin + '.json.gz?cb=' + Math.floor(Date.now() / 3600000), { cache: 'no-store' }).then(function (r) {
      if (!r.ok) throw new Error(coin + ' ' + r.status);
      return r.arrayBuffer();
    }).then(function (buf) {
      var b = new Uint8Array(buf);
      if (b[0] === 0x1f && b[1] === 0x8b && W.DecompressionStream) {
        return new Response(new Blob([buf]).stream().pipeThrough(new W.DecompressionStream('gzip'))).text().then(JSON.parse);
      }
      return JSON.parse(new TextDecoder().decode(b));
    });
  }

  var ST = { coin: 'btc', cache: {}, measure: 'mvrv', mode: 'level', span: 'all', dv: null };
  var COINS = [['btc', 'Bitcoin'], ['eth', 'Ethereum'], ['ltc', 'Litecoin'], ['doge', 'Dogecoin'], ['bch', 'Bitcoin Cash'], ['xrp', 'XRP'], ['ada', 'Cardano']];

  function tile(k, v, s, c) {
    return '<div class="ocl-t"><div class="k">' + esc(k) + '</div><div class="v' + (c ? ' ' + c : '') + '">' + v + '</div>' +
      (s ? '<div class="s">' + s + '</div>' : '') + '</div>';
  }
  function zoneCls(z) { return !z ? 'm' : (z.id === 'deep' || z.id === 'under') ? 'g' : (z.id === 'rich' || z.id === 'hot') ? 'r' : 'a'; }
  function readText(name, s, zs) {
    if (!fin(s.mvrv)) return name + ': price ' + money(s.price) + ' on ' + s.date + ' (' + fmtP(s.price_1y) + ' on a year). Coin Metrics has no MVRV for this coin.';
    var z = s.zone, zr = null;
    zs.forEach(function (r) { if (z && r.id === z.id) zr = r; });
    var t = name + ' trades at ' + money(s.price) + ', ' + (s.pvr >= 0 ? fmtP(s.pvr) + ' above' : fmtP(Math.abs(s.pvr)).replace('+', '') + ' below') +
      ' the average price holders paid (realized price ' + money(s.real) + '). MVRV ' + s.mvrv.toFixed(2) +
      (fin(s.mvrv_rank) ? ' is higher than only ' + s.mvrv_rank + '% of all days on record' : '') + ', zone: ' + (z ? z.name.toLowerCase() : '–') + '.';
    if (zr && zr.days >= 60) t += ' Past days in this zone saw a median ' + fmtP(zr.med365, 0) + ' over the next year (' + zr.up365 + '% of days ended higher, ' + zr.days.toLocaleString('en-US') + ' days).';
    if (fin(s.adr_yoy)) t += ' Active addresses ' + (s.adr_yoy >= 0 ? 'up ' : 'down ') + Math.abs(s.adr_yoy).toFixed(0) + '% on a year.';
    if (fin(s.flow)) t += ' Over 30 days ' + fmtN(Math.abs(s.flow), 0) + ' coins ' + (s.flow < 0 ? 'left exchanges (held off exchange)' : 'moved onto exchanges (ready to sell)') + '.';
    return t;
  }

  function render(host) {
    var dv = ST.dv, s = summary(dv), zs = zoneStudy(dv), name = '';
    COINS.forEach(function (c) { if (c[0] === ST.coin) name = c[1]; });
    var h = '';
    h += '<div class="ocl-read" id="ocl-read">' + esc(readText(name, s, zs)) + '</div>';
    h += '<div class="ocl-tiles">';
    h += tile('Price', money(s.price), fmtP(s.price_1y) + ' on a year', '');
    h += tile('MVRV', fin(s.mvrv) ? s.mvrv.toFixed(2) : '–', (fin(s.mvrv_rank) ? 'rank ' + s.mvrv_rank + ' of 100 in its record' : '') + (fin(s.mvrv_1y) ? ' · ' + s.mvrv_1y.toFixed(2) + ' a year ago' : ''), zoneCls(s.zone));
    h += tile('Realized price', money(s.real), fin(s.pvr) ? 'price ' + fmtP(s.pvr) + ' vs it' : '', '');
    if (fin(s.adr)) h += tile('Active addresses', fmtN(s.adr, 0), '30-day avg · ' + fmtP(s.adr_yoy) + ' on a year', cls(s.adr_yoy));
    if (fin(s.tx)) h += tile('Transactions', fmtN(s.tx, 0), '30-day avg · ' + fmtP(s.tx_yoy) + ' on a year', cls(s.tx_yoy));
    if (fin(s.hash)) h += tile('Hash rate', fmtN(s.hash, 0), 'TH/s 30-day avg · ' + fmtP(s.hash_yoy) + ' on a year', cls(s.hash_yoy));
    if (fin(s.exsh)) h += tile('On exchanges', s.exsh.toFixed(2) + '%', 'of supply · ' + (fin(s.exsh_1y) ? (s.exsh_1y > 0 ? '+' : '') + s.exsh_1y.toFixed(2) + ' pts on a year' : ''), cls(s.exsh_1y, true));
    if (fin(s.flow)) h += tile('Exchange net flow 30d', (s.flow > 0 ? '+' : '') + fmtN(s.flow, 0), (fin(s.flow_pct) ? fmtP(s.flow_pct, 2) + ' of supply' : '') + ' · ' + (s.flow < 0 ? 'leaving' : 'arriving'), cls(s.flow, true));
    h += '</div>';
    // chart
    var ms = MEASURES.filter(function (m) { return dv[m.id].some(fin); });
    if (!ms.some(function (m) { return m.id === ST.measure; })) ST.measure = ms.length ? ms[0].id : 'mvrv';
    h += '<h3>Price and realized price since ' + (dv.dates[Math.max(0, firstIdx(dv.price))] || '').slice(0, 4) + '</h3><div class="ocl-box">';
    h += '<div class="ocl-ctl"><select id="ocl-m" aria-label="Measure under the price">' + ms.map(function (m) { return '<option value="' + m.id + '"' + (m.id === ST.measure ? ' selected' : '') + '>' + esc(m.name) + '</option>'; }).join('') + '</select>';
    h += '<span class="ocl-sw" id="ocl-mode"><button data-v="level"' + (ST.mode === 'level' ? ' class="on"' : '') + '>Level</button><button data-v="yoy"' + (ST.mode === 'yoy' ? ' class="on"' : '') + '>Change on a year</button></span>';
    h += '<span class="ocl-sw" id="ocl-span"><button data-v="all"' + (ST.span === 'all' ? ' class="on"' : '') + '>All</button><button data-v="5y"' + (ST.span === '5y' ? ' class="on"' : '') + '>5Y</button><button data-v="2y"' + (ST.span === '2y' ? ' class="on"' : '') + '>2Y</button></span></div>';
    h += '<canvas id="ocl-cv" height="380"></canvas><div class="ocl-hov" id="ocl-hov">Hover the chart for a date.</div>' + src(s.date) + '</div>';
    // zone study
    if (zs.some(function (r) { return r.days; })) {
      h += '<h3>What MVRV zones led to</h3><div class="ocl-box ocl-tw"><table><thead><tr><th>Zone</th><th>Days</th><th>Next 3 months</th><th>Next 12 months</th><th>Ended higher</th><th>Worst 12 months</th><th>Before 2018</th><th>2018 on</th></tr></thead><tbody>';
      zs.forEach(function (r) {
        var now = s.zone && s.zone.id === r.id;
        h += '<tr' + (now ? ' class="now"' : '') + '><td>' + esc(r.name) + (now ? ' · today' : '') + '</td><td>' + (r.days ? r.days.toLocaleString('en-US') : '–') + '</td>' +
          '<td class="' + cls(r.med90) + '">' + fmtP(r.med90, 0) + '</td><td class="' + cls(r.med365) + '">' + fmtP(r.med365, 0) + '</td>' +
          '<td>' + (fin(r.up365) ? r.up365 + '%' : '–') + '</td><td class="' + cls(r.worst365) + '">' + fmtP(r.worst365, 0) + '</td>' +
          '<td class="' + cls(r.early.med365) + '">' + fmtP(r.early.med365, 0) + (r.early.days ? ' <span class="m">(' + r.early.days + ')</span>' : '') + '</td>' +
          '<td class="' + cls(r.late.med365) + '">' + fmtP(r.late.med365, 0) + (r.late.days ? ' <span class="m">(' + r.late.days + ')</span>' : '') + '</td></tr>';
      });
      h += '</tbody></table><div class="ocl-note">Medians of the price change after every day spent in the zone. Days overlap, so a zone with few separate episodes can look stronger than it is: compare the two halves before leaning on a row.</div>' + src(s.date) + '</div>';
    }
    // years
    var yr = years(dv).reverse();
    if (yr.length) {
      h += '<h3>Year by year</h3><div class="ocl-box ocl-tw"><table><thead><tr><th>Year</th><th>Price</th><th>MVRV at year end</th><th>Active addresses</th><th>Transactions</th>' + (dv.hash.some(fin) ? '<th>Hash rate</th>' : '') + (dv.exsh.some(fin) ? '<th>On exchanges (pts)</th>' : '') + '</tr></thead><tbody>';
      yr.forEach(function (r) {
        h += '<tr><td>' + r.year + (r.partial ? ' so far' : '') + '</td><td class="' + cls(r.price) + '">' + fmtP(r.price, 0) + '</td>' +
          '<td class="' + zoneCls(zoneOf(r.mvrv)) + '">' + (fin(r.mvrv) ? r.mvrv.toFixed(2) : '–') + '</td>' +
          '<td class="' + cls(r.adr) + '">' + fmtP(r.adr, 0) + '</td><td class="' + cls(r.tx) + '">' + fmtP(r.tx, 0) + '</td>' +
          (dv.hash.some(fin) ? '<td class="' + cls(r.hash) + '">' + fmtP(r.hash, 0) + '</td>' : '') +
          (dv.exsh.some(fin) ? '<td class="' + cls(r.exsh, true) + '">' + (fin(r.exsh) ? (r.exsh > 0 ? '+' : '') + r.exsh.toFixed(2) : '–') + '</td>' : '') + '</tr>';
      });
      h += '</tbody></table>' + src(s.date) + '</div>';
    }
    h += '<h3>Largest coins, Bitcoin first</h3><div class="ocl-box ocl-tw" id="ocl-board"><div class="ocl-note">Loading the coin board…</div></div>';
    host.querySelector('#ocl-body').innerHTML = h;
    wire(host);
    draw(host);
  }
  function firstIdx(a) { for (var i = 0; i < a.length; i++) if (fin(a[i])) return i; return -1; }

  function wire(host) {
    var sel = host.querySelector('#ocl-m');
    if (sel) sel.onchange = function () { ST.measure = sel.value; draw(host); };
    [['#ocl-mode', 'mode'], ['#ocl-span', 'span']].forEach(function (p) {
      var g = host.querySelector(p[0]);
      if (!g) return;
      g.onclick = function (e) {
        var b = e.target.closest('button');
        if (!b) return;
        ST[p[1]] = b.getAttribute('data-v');
        Array.prototype.forEach.call(g.querySelectorAll('button'), function (x) { x.classList.toggle('on', x === b); });
        draw(host);
      };
    });
  }

  function lowerSeries() {
    var dv = ST.dv, m = null;
    MEASURES.forEach(function (x) { if (x.id === ST.measure) m = x; });
    var p = monthlyOrDaily(dv.dates, dv[ST.measure]);
    if (ST.mode === 'yoy') p = yoySeries(monthly(dv.dates, dv[ST.measure]), m && m.pct);
    return { m: m, p: p };
  }
  function monthlyOrDaily(dates, a) {
    var out = [];
    for (var i = 0; i < dates.length; i++) if (fin(a[i])) out.push([dates[i], a[i]]);
    // thin to roughly one point a week so the canvas stays quick
    if (out.length > 2400) { var k = Math.ceil(out.length / 2400), t = []; for (i = 0; i < out.length; i += k) t.push(out[i]); t.push(out[out.length - 1]); out = t; }
    return out;
  }

  function draw(host) {
    var cv = host.querySelector('#ocl-cv');
    if (!cv || !ST.dv) return;
    var dv = ST.dv, dpr = W.devicePixelRatio || 1, w = cv.clientWidth || 800, H = W.innerWidth < 640 ? 320 : 380;
    cv.width = Math.round(w * dpr); cv.height = Math.round(H * dpr); cv.style.height = H + 'px';
    var g = cv.getContext('2d');
    if (!g) return;
    g.setTransform(dpr, 0, 0, dpr, 0, 0);
    g.clearRect(0, 0, w, H);
    var price = monthlyOrDaily(dv.dates, dv.price), real = monthlyOrDaily(dv.dates, dv.real), low = lowerSeries();
    var tEnd = price.length ? tms(price[price.length - 1][0]) : Date.now();
    var tStart = price.length ? tms(price[0][0]) : tEnd - 10 * 365 * DAY;
    if (ST.span === '5y') tStart = Math.max(tStart, tEnd - 5 * 365 * DAY);
    if (ST.span === '2y') tStart = Math.max(tStart, tEnd - 2 * 365 * DAY);
    function inR(a) { return a.filter(function (x) { var t = tms(x[0]); return t >= tStart && t <= tEnd; }); }
    price = inR(price); real = inR(real); var lp = inR(low.p);
    var L = 8, R = 64, T1 = 8, B1 = Math.round(H * 0.6), T2 = B1 + 22, B2 = H - 20;
    function x(t) { return L + (t - tStart) / Math.max(1, tEnd - tStart) * (w - L - R); }
    // top: log price + realized
    var vals = price.concat(real).map(function (p) { return p[1]; }).filter(function (v) { return v > 0; });
    if (!vals.length) return;
    var lo = Math.log(Math.min.apply(null, vals)), hi = Math.log(Math.max.apply(null, vals));
    if (hi - lo < 0.1) { hi += 0.05; lo -= 0.05; }
    function y1(v) { return B1 - (Math.log(v) - lo) / (hi - lo) * (B1 - T1); }
    g.font = '10px ui-monospace,Menlo,monospace'; g.fillStyle = '#5c6b82'; g.strokeStyle = '#131b28'; g.lineWidth = 1;
    // year grid
    var y0 = new Date(tStart).getUTCFullYear() + 1, y9 = new Date(tEnd).getUTCFullYear(), step = (y9 - y0) > 8 ? 2 : 1;
    for (var yy = y0; yy <= y9; yy += step) {
      var xx = x(Date.UTC(yy, 0, 1));
      g.beginPath(); g.moveTo(xx, T1); g.lineTo(xx, B2); g.stroke();
      g.fillText(String(yy), xx + 2, H - 6);
    }
    // price axis labels (powers of 10 and halves)
    for (var e = Math.floor(lo / Math.LN10); e <= Math.ceil(hi / Math.LN10); e++) {
      [1, 3].forEach(function (mul) {
        var v = mul * Math.pow(10, e), lv = Math.log(v);
        if (lv < lo || lv > hi) return;
        var yv = y1(v);
        g.beginPath(); g.moveTo(L, yv); g.lineTo(w - R, yv); g.stroke();
        g.fillText('$' + (v >= 1 ? fmtN(v, 0) : String(+v.toPrecision(1))), w - R + 4, yv + 3);
      });
    }
    function line(arr, yf, col, wdt, dash) {
      g.beginPath(); g.strokeStyle = col; g.lineWidth = wdt; g.setLineDash(dash || []);
      var on = false;
      arr.forEach(function (p) { var X = x(tms(p[0])), Y = yf(p[1]); if (!fin(Y)) return; if (!on) { g.moveTo(X, Y); on = true; } else g.lineTo(X, Y); });
      g.stroke(); g.setLineDash([]);
    }
    line(real.filter(function (p) { return p[1] > 0; }), y1, '#33d6ff', 1.4, [5, 3]);
    line(price.filter(function (p) { return p[1] > 0; }), y1, ST.coin === 'btc' ? '#f7931a' : '#e6edf7', 1.6);
    g.fillStyle = '#9aa9bf';
    g.fillText('Price (log)', L + 4, T1 + 10);
    g.fillStyle = '#33d6ff'; g.fillText('Realized price', L + 76, T1 + 10);
    // bottom: chosen measure
    var lv2 = lp.map(function (p) { return p[1]; });
    var lines = (ST.mode === 'level' && low.m && low.m.lines) || [0];
    if (lv2.length) {
      // robust scale: a few extreme early days (e.g. MVRV 150 in 2010) would flatten the rest
      var srt = lv2.slice().sort(function (a, b) { return a - b; }), qn = srt.length;
      var qlo = qn > 60 ? srt[Math.floor(qn * 0.01)] : srt[0], qhi = qn > 60 ? srt[Math.ceil(qn * 0.99) - 1] : srt[qn - 1];
      var lo2 = Math.min.apply(null, [qlo].concat(lines)), hi2 = Math.max.apply(null, [qhi].concat(lines));
      if (hi2 === lo2) { hi2 += 1; lo2 -= 1; }
      var pad = (hi2 - lo2) * 0.06; lo2 -= pad; hi2 += pad;
      var y2 = function (v) { return B2 - (v - lo2) / (hi2 - lo2) * (B2 - T2); };
      g.strokeStyle = '#2a3446'; g.setLineDash([3, 3]);
      lines.forEach(function (lv) { if (lv < lo2 || lv > hi2) return; g.beginPath(); g.moveTo(L, y2(lv)); g.lineTo(w - R, y2(lv)); g.stroke(); g.fillStyle = '#5c6b82'; g.fillText(fmtN(lv, 1), w - R + 4, y2(lv) + 3); });
      g.setLineDash([]);
      g.fillStyle = '#5c6b82'; g.fillText(fmtN(hi2, 1), w - R + 4, T2 + 8); g.fillText(fmtN(lo2, 1), w - R + 4, B2);
      // fill MVRV zones colour under the line: green below 1, red above 3.5
      g.save(); g.beginPath(); g.rect(L, T2 - 2, w - L - R, B2 - T2 + 4); g.clip();
      line(lp, y2, '#39ff14', 1.3);
      g.restore();
      g.fillStyle = '#9aa9bf';
      g.fillText((low.m ? low.m.name : '') + (ST.mode === 'yoy' ? (low.m && low.m.pct ? ', % change on a year' : ', change on a year') : ''), L + 4, T2 - 6);
      ST._y2 = y2;
    }
    ST._geo = { x: x, tStart: tStart, tEnd: tEnd, L: L, R: R, w: w, price: price, real: real, low: lp };
    cv.onmousemove = function (ev) {
      var r = cv.getBoundingClientRect(), mx = ev.clientX - r.left, G = ST._geo;
      if (!G || mx < G.L || mx > G.w - G.R) return;
      var t = G.tStart + (mx - G.L) / (G.w - G.L - G.R) * (G.tEnd - G.tStart);
      function near(a) { var b = null, bd = Infinity; a.forEach(function (p) { var d = Math.abs(tms(p[0]) - t); if (d < bd) { bd = d; b = p; } }); return b; }
      var p = near(G.price), q = near(G.real), l = near(G.low), hv = host.querySelector('#ocl-hov');
      if (hv && p) hv.textContent = p[0] + ' · price ' + money(p[1]) + (q ? ' · realized ' + money(q[1]) : '') + (l ? ' · ' + (low.m ? low.m.name : '') + ' ' + fmtN(l[1], 2) + (ST.mode === 'yoy' && low.m && low.m.pct ? '%' : '') : '');
    };
  }

  function loadBoard(host) {
    var box = host.querySelector('#ocl-board');
    if (!box) return;
    if (ST.board) { paintBoard(box, ST.board); return; }
    fetch(S3 + 'data/crypto-map.json?cb=' + Math.floor(Date.now() / 3600000), { cache: 'no-store' }).then(function (r) { return r.ok ? r.json() : null; }).then(function (map) {
      var tiles = ((map && map.tiles) || []).slice().sort(function (a, b) { return (a.rk || 9e9) - (b.rk || 9e9); });
      var want = tiles.slice(0, 30).map(function (t) { return [String(t.t || '').toLowerCase(), t.n || t.t]; }).filter(function (c) { return c[0]; });
      if (!want.some(function (c) { return c[0] === 'btc'; })) want.unshift(['btc', 'Bitcoin']);
      var rows = [], i = 0, live = 0;
      function next() {
        if (i >= want.length) return Promise.resolve();
        var c = want[i++];
        var p = ST.cache[c[0]] ? Promise.resolve(ST.cache[c[0]]) : getBank(c[0]).catch(function () { return null; });
        return p.then(function (b) {
          if (b && b.m && (b.m.CapMVRVCur || b.m.AdrActCnt)) { rows.push(boardRow(c[0].toUpperCase(), c[1], b)); live++; }
          return next();
        });
      }
      return Promise.all([next(), next(), next(), next()]).then(function () {
        var order = {};
        want.forEach(function (c, k) { order[c[0].toUpperCase()] = k; });
        rows.sort(function (a, b) { return a.sym === 'BTC' ? -1 : b.sym === 'BTC' ? 1 : order[a.sym] - order[b.sym]; });
        ST.board = rows;
        paintBoard(box, rows);
      });
    }).catch(function () { box.innerHTML = '<div class="ocl-note">The coin board could not load just now.</div>'; });
  }
  function paintBoard(box, rows) {
    var h = '<table><thead><tr><th>Coin</th><th>Price</th><th>1 year</th><th>MVRV</th><th>Rank in record</th><th>vs realized</th><th>Active addresses, yr</th><th>Transactions, yr</th></tr></thead><tbody>';
    rows.forEach(function (r) {
      h += '<tr data-c="' + esc(r.sym.toLowerCase()) + '" data-n="' + esc(r.name) + '"' + (r.sym.toLowerCase() === ST.coin ? ' class="now"' : '') + '><td>' + esc(r.sym) + ' <span class="m">' + esc(r.name) + '</span></td><td>' + money(r.price) + '</td>' +
        '<td class="' + cls(r.y1) + '">' + fmtP(r.y1, 0) + '</td><td class="' + zoneCls(zoneOf(r.mvrv)) + '">' + (fin(r.mvrv) ? r.mvrv.toFixed(2) : '–') + '</td>' +
        '<td>' + (fin(r.rank) ? r.rank : '–') + '</td><td class="' + cls(r.pvr) + '">' + fmtP(r.pvr, 0) + '</td>' +
        '<td class="' + cls(r.adr_yoy) + '">' + fmtP(r.adr_yoy, 0) + '</td><td class="' + cls(r.tx_yoy) + '">' + fmtP(r.tx_yoy, 0) + '</td></tr>';
    });
    h += '</tbody></table><div class="ocl-note">Coins in market value order from the crypto map, kept where Coin Metrics publishes network data. MVRV green below 1 (price under what holders paid), red above 2.5. Click a coin to open it above.</div>' + src(null);
    box.innerHTML = h;
    box.onclick = function (e) {
      var tr = e.target.closest('tr[data-c]');
      if (!tr) return;
      var c = tr.getAttribute('data-c');
      if (!COINS.some(function (x) { return x[0] === c; })) COINS.push([c, tr.getAttribute('data-n') || c.toUpperCase()]);
      open(c);
      var hostEl = W.document.getElementById('ocl');
      if (hostEl && hostEl.scrollIntoView) hostEl.scrollIntoView({ behavior: 'smooth', block: 'start' });
    };
  }

  function switcher() {
    return COINS.map(function (c) { return '<button data-c="' + c[0] + '"' + (c[0] === ST.coin ? ' class="on"' : '') + '>' + c[0].toUpperCase() + '</button>'; }).join('');
  }
  function open(coin) {
    var host = W.document.getElementById('ocl');
    if (!host) return Promise.resolve();
    ST.coin = coin;
    var sw = host.querySelector('#ocl-coins');
    if (sw) sw.innerHTML = switcher();
    var body = host.querySelector('#ocl-body');
    var p = ST.cache[coin] ? Promise.resolve(ST.cache[coin]) : getBank(coin);
    if (!ST.cache[coin] && body) body.insertAdjacentHTML('afterbegin', '<div class="ocl-note" id="ocl-wait">Loading ' + coin.toUpperCase() + ' history…</div>');
    return p.then(function (b) {
      ST.cache[coin] = b;
      ST.dv = derive(align(b));
      render(host);
      loadBoard(host);
      try { if (W.history && W.history.replaceState) W.history.replaceState(null, '', '#coin=' + coin); } catch (e) { /* ignore */ }
    }).catch(function () {
      if (body) body.innerHTML = '<div class="ocl-note">Coin Metrics history for ' + esc(coin.toUpperCase()) + ' could not load just now.</div>';
    });
  }

  function mount() {
    var d = W.document;
    if (!d) return;
    var host = d.getElementById('ocl');
    if (!host || host.getAttribute('data-ocl')) return;
    host.setAttribute('data-ocl', '1');
    host.setAttribute('data-jh-own-order', '');
    if (!d.getElementById('ocl-css')) { var st = d.createElement('style'); st.id = 'ocl-css'; st.textContent = CSS; d.head.appendChild(st); }
    var m = /coin=([a-z0-9_]+)/.exec(W.location ? W.location.hash : '');
    if (m) { ST.coin = m[1]; if (!COINS.some(function (c) { return c[0] === m[1]; })) COINS.push([m[1], m[1].toUpperCase()]); }
    host.innerHTML = '<div class="ocl-top"><h2>Live on-chain read</h2><span class="ocl-sw" id="ocl-coins">' + switcher() + '</span></div><div id="ocl-body"><div class="ocl-note">Loading Coin Metrics history…</div></div>';
    host.querySelector('#ocl-coins').onclick = function (e) { var b = e.target.closest('button'); if (b) open(b.getAttribute('data-c')); };
    var rt = null;
    W.addEventListener('resize', function () { clearTimeout(rt); rt = setTimeout(function () { draw(host); }, 150); });
    open(ST.coin);
  }

  var api = { align: align, derive: derive, summary: summary, zoneStudy: zoneStudy, years: years, monthly: monthly, yoySeries: yoySeries,
    rankInRecord: rankInRecord, zoneOf: zoneOf, boardRow: boardRow, ZONES: ZONES, open: open, state: function () { return ST; } };
  W.JHOnchainLive = api;
  if (typeof module !== 'undefined' && module.exports) module.exports = api;
  if (W.document) {
    if (W.document.readyState === 'loading') W.document.addEventListener('DOMContentLoaded', mount);
    else mount();
  }
})();
