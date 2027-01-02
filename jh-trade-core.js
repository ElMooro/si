/* jh-trade-core.js 1.0.0 jh-reskin-skip - the arithmetic of the trading journal (trade-journal.html), no page and no network in it.
   Khalid, 2027-01-01 17:11 UTC: "I just came across a cool feature: Trading journal".
   1. reads the file a broker or an exchange lets you download (any CSV with a date, a symbol, buy or sell, a quantity and a price)
   2. turns single buys and sells into trades, from the first buy until nothing is left
   3. works out results, habits, risk, and the same dollars in the S&P 500 over the same days
   The engine (justhodl-trade-journal) keeps the trades; its own copy of derive() is held against this one by tests/fixtures/trading-journal/derive.json. */
(function (root, make) { var api = make(); if (typeof module === 'object' && module.exports) module.exports = api; else root.JHTradeCore = api; })(typeof window !== 'undefined' ? window : globalThis, function () {
  'use strict';
  var DAY = 864e5;
  function ok(v) { return typeof v === 'number' && isFinite(v); }
  function sum(a) { var s = 0; for (var i = 0; i < a.length; i++) s += a[i]; return s; }
  function mean(a) { return a.length ? sum(a) / a.length : null; }
  function median(a) { if (!a.length) return null; var b = a.slice().sort(function (x, y) { return x - y; }), m = b.length >> 1; return b.length % 2 ? b[m] : (b[m - 1] + b[m]) / 2; }
  function quant(b, q) { if (!b.length) return null; var i = (b.length - 1) * q, l = Math.floor(i); return b[l] + (b[Math.min(b.length - 1, l + 1)] - b[l]) * (i - l); }
  function sd(a) { if (a.length < 2) return null; var m = mean(a); return Math.sqrt(sum(a.map(function (x) { return (x - m) * (x - m); })) / (a.length - 1)); }
  function r(v, n) { var k = Math.pow(10, n); return Math.round(v * k) / k; }
  function ms(d) { return Date.parse(d + 'T00:00:00Z'); }
  function iso(t) { return new Date(t).toISOString().slice(0, 10); }
  function days(a, b) { return Math.round((ms(b) - ms(a)) / DAY); }
  function hash(s) { var a = 0x811c9dc5, b = 0x1000193; for (var i = 0; i < s.length; i++) { a = Math.imul(a ^ s.charCodeAt(i), 16777619) >>> 0; b = Math.imul(b + s.charCodeAt(i), 2654435761) >>> 0; b ^= b >>> 15; } return ('0000000' + a.toString(16)).slice(-8) + ('0000000' + (b >>> 0).toString(16)).slice(-8).slice(0, 4); }
  function rng(seed) { var s = seed >>> 0 || 1; return function () { s = (s + 0x6D2B79F5) >>> 0; var t = s; t = Math.imul(t ^ (t >>> 15), t | 1); t ^= t + Math.imul(t ^ (t >>> 7), t | 61); return ((t ^ (t >>> 14)) >>> 0) / 4294967296; }; }

  /* ---------- 1. reading a file ---------- */
  function rowsOf(text) {
    text = String(text || '').replace(/^\uFEFF/, '').replace(/\r\n?/g, '\n');
    var head = text.split('\n').slice(0, 40).join('\n'), best = ',', bn = 0;
    [',', ';', '\t', '|'].forEach(function (d) { var n = split(head, d).map(function (x) { return x.length; }).filter(function (k) { return k >= 4; }).length; if (n > bn) { bn = n; best = d; } });
    return { rows: split(text, best), by: best };
  }
  function split(text, d) {
    var out = [], row = [], cell = '', q = false, i, c;
    for (i = 0; i < text.length; i++) {
      c = text[i];
      if (q) { if (c === '"') { if (text[i + 1] === '"') { cell += '"'; i++; } else q = false; } else cell += c; }
      else if (c === '"' && !cell.trim()) { q = true; cell = ''; }
      else if (c === d) { row.push(cell.trim()); cell = ''; }
      else if (c === '\n') { row.push(cell.trim()); if (row.some(function (x) { return x; })) out.push(row); row = []; cell = ''; }
      else cell += c;
    }
    row.push(cell.trim()); if (row.some(function (x) { return x; })) out.push(row);
    return out;
  }
  function num(s, comma) {
    if (ok(s)) return s;
    s = String(s == null ? '' : s).trim(); if (!s) return null;
    var neg = /^\(.*\)$/.test(s) || /^[^\d]*[-\u2212]/.test(s) || /\d-$/.test(s);
    if (comma) s = s.replace(/[.\s\u00a0']/g, '').replace(',', '.'); else s = s.replace(/[,\s\u00a0']/g, '');
    var m = /\d*\.?\d+(?:e[-+]?\d+)?/i.exec(s); if (!m) return null;
    var v = parseFloat(m[0]); return isFinite(v) ? (neg ? -v : v) : null;
  }
  var MON = { jan: 1, feb: 2, mar: 3, apr: 4, may: 5, jun: 6, jul: 7, aug: 8, sep: 9, oct: 10, nov: 11, dec: 12 };
  function ymd(y, m, d) { y = +y; m = +m; d = +d; if (y < 100) y += y < 70 ? 2000 : 1900; if (m < 1 || m > 12 || d < 1 || d > 31 || y < 1970 || y > 2100) return null; var s = y + '-' + ('0' + m).slice(-2) + '-' + ('0' + d).slice(-2); return iso(ms(s)) === s ? s : null; }
  /* a date and, where the file has one, the time of day: {d, t}. order: 'mdy' or 'dmy' for 3/4/2026 */
  function when(s, order) {
    s = String(s == null ? '' : s).trim().replace(/^.*\bas of\s+(?=\d)/i, ''); if (!s) return null;
    var m, d = null, t = (m = /(\d{1,2}):(\d{2})(?::(\d{2}))?\s*([ap]\.?m\.?)?/i.exec(s)) ? [+m[1] % (m[4] ? 12 : 24) + (/^p/i.test(m[4] || '') ? 12 : 0), +m[2], +(m[3] || 0)] : null;
    if ((m = /^(\d{4})[-\/.](\d{1,2})[-\/.](\d{1,2})/.exec(s))) d = ymd(m[1], m[2], m[3]);
    else if ((m = /^(\d{4})(\d{2})(\d{2})(?:[;, ]?(\d{2})(\d{2})(\d{2}))?(?!\d)/.exec(s))) { d = ymd(m[1], m[2], m[3]); if (m[4]) t = [+m[4], +m[5], +m[6]]; }
    else if ((m = /^(\d{1,2})[-\/.](\d{1,2})[-\/.](\d{2,4})/.exec(s))) d = order === 'dmy' ? ymd(m[3], m[2], m[1]) : ymd(m[3], m[1], m[2]);
    else if ((m = /^(?:[a-z]{3,9},?\s+)?([a-z]{3})[a-z]*\.?\s+(\d{1,2})(?:st|nd|rd|th)?,?\s+(\d{4})/i.exec(s)) && MON[m[1].toLowerCase()]) d = ymd(m[3], MON[m[1].toLowerCase()], m[2]);
    else if ((m = /^(?:[a-z]{3,9},?\s+)?(\d{1,2})[- ]([a-z]{3})[a-z]*\.?[- ,]+(\d{2,4})/i.exec(s)) && MON[m[2].toLowerCase()]) d = ymd(m[3], MON[m[2].toLowerCase()], m[1]);
    else if (/^\d{10}(\.\d+)?$/.test(s)) { d = iso(+s * 1000); t = null; } else if (/^\d{13}$/.test(s)) { d = iso(+s); t = null; }
    return d ? { d: d, t: t ? t.map(function (x) { return ('0' + x).slice(-2); }).join(':') : '' } : null;
  }
  function norm(h) { return String(h || '').toLowerCase().replace(/\([^)]*\)/g, ' ').replace(/[^a-z0-9%]+/g, ' ').trim(); }
  /* what a column is called in the files of the common brokers and exchanges, the surest names first */
  var NAMES = {
    date: ['filled time', 'execution time', 'exec time', 'trade date', 'activity date', 'run date', 'transaction date', 'transactiondate', 'date time', 'datetime', 'date', 'timestamp', 'filled at', 'executed at', 'created at', 'time', 'opened', 'update time', 'order time', 'placed time', 'process date', 'settlement date', 'settle date'],
    time: ['time', 'exec time', 'execution time', 'trade time'],
    symbol: ['symbol', 'ticker', 'instrument', 'pair', 'market', 'product', 'asset', 'coin', 'stock', 'security', 'underlying', 'product id', 'symbol cusip'],
    side: ['side', 'buy sell', 'b s', 'trans code', 'action', 'transaction type', 'transactiontype', 'trade type', 'type', 'direction', 'operation', 'order type', 'description', 'activity type', 'transaction'],
    qty: ['filled qty', 'filled quantity', 'filled', 'executed qty', 'exec qty', 'quantity transacted', 'quantity', 'qty', 'shares', 'no of shares', 'number of shares', 'units', 'vol', 'executed', 'volume', 'size', 'amount'],
    price: ['avg price', 'average price', 'avg fill price', 'average fill price', 'fill price', 'filled price', 'exec price', 'execution price', 'executed price', 't price', 'trade price', 'price share', 'price at transaction', 'spot price at transaction', 'price per share', 'price', 'rate', 'unit price'],
    amount: ['net amount', 'amount', 'proceeds', 'subtotal', 'total', 'cost', 'value', 'net cash', 'gross amount', 'notional'],
    status: ['status', 'state', 'order status'],
    id: ['txid', 'trade id', 'tradeid', 'exec id', 'execution id', 'transaction id', 'id', 'order id', 'order no', 'order number', 'reference'],
    kind: ['asset category', 'security type', 'securitytype', 'asset class', 'asset type', 'instrument type', 'product type'],
    cur: ['currency', 'price currency', 'currency primary', 'ccy', 'trade currency'],
    acct: ['account', 'account number', 'account name', 'clientaccountid', 'account id']
  };
  function roleScore(h, role) { var i = NAMES[role].indexOf(norm(h)); return i < 0 ? 0 : 1 - i / (NAMES[role].length * 1.6); }
  function isFee(h) { var n = norm(h); return /\b(fees?|comm|commissions?)\b/.test(n) && !/currency|asset|coin|type|rate|%/.test(n); }
  function headerRow(rows) {
    var best = -1, bs = 2.1;
    for (var i = 0; i < Math.min(rows.length, 60); i++) {
      var x = rows[i], s = 0; if (x.length < 4) continue;
      ['date', 'symbol', 'side', 'qty', 'price', 'amount'].forEach(function (k) { s += Math.max.apply(null, x.map(function (h) { return roleScore(h, k); })) > 0 ? 1 : 0; });
      if (x.some(isFee)) s += 0.5; if (x.some(function (c) { return /^\$?-?\d[\d,.]*$/.test(c); })) s -= 2;
      if (s > bs) { bs = s; best = i; }
    }
    return best;
  }
  var CASHY = { SPAXX: 1, FDRXX: 1, FCASH: 1, SPRXX: 1, FZFXX: 1, SWVXX: 1, SNVXX: 1, SNOXX: 1, VMFXX: 1, VMRXX: 1, QACDS: 1, CORE: 1, FDLXX: 1, CASH: 1, USD: 1 };
  /* buy, sell, split, or the plain name of what a line is instead */
  function sideOf(s) {
    s = String(s || '').trim().toLowerCase(); if (!s) return null;
    if (/^(bto|stc|sto|btc|oexp|oasgn|ocexp)$/.test(s) || /\b(to open|to close)\b/.test(s) && /\b(call|put|option)/.test(s)) return { k: 'option' };
    if (/^spl|^sps|\b(stock|share|reverse|forward)\s*split\b|^split/.test(s)) return { k: 'split' };
    if (/dividend|^cdiv|^mdiv|^div\b|distribution|cap(ital)? gain|qualified|return of capital/.test(s) && !/reinvest/.test(s)) return { k: 'dividend' };
    if (/interest|^int\b|^slip|lending|margin int/.test(s)) return { k: 'interest' };
    if (/cancel|reject|expire/.test(s)) return { k: 'not done' };
    if (/reward|staking|airdrop|learning|earn\b|promo|bonus/.test(s)) return { k: 'reward' };
    if (/convert|swap\b|exchange\b/.test(s)) return { k: 'coin swapped for another coin' };
    if (/reinvest/.test(s)) return /dividend/.test(s) && !/share|purchase|bought|invest shares|reinvestment/.test(s) ? { k: 'dividend' } : { k: 'B' };
    if (/^(s|ss|sld)$|\bsells?\b|\bsold\b|\bsale\b|^sell|liquidat/.test(s)) return { k: 'S', short: /short/.test(s) && !/shortfall/.test(s), cover: false };
    if (/^(b|bot)$|\bbuys?\b|\bbought\b|\bpurchase[ds]?\b|^buy|\bcover\b/.test(s)) return { k: 'B', cover: /cover/.test(s) };
    if (/deposit|withdraw|transfer|wire|ach|receive|send|sent|contribution|journal|moneylink|funds/.test(s)) return { k: 'money or coins moved' };
    if (/fee|tax|adr|withh/.test(s)) return { k: 'fee or tax line' };
    return null;
  }
  var DOLLARS = { USD: 1, USDT: 1, USDC: 1, BUSD: 1, FDUSD: 1, TUSD: 1, DAI: 1, USDP: 1, ZUSD: 1, '': 1, $: 1 };
  var KRAK = { XBT: 'BTC', XXBT: 'BTC', XETH: 'ETH', XXRP: 'XRP', XXLM: 'XLM', XLTC: 'LTC', XDG: 'DOGE', XXDG: 'DOGE', XETC: 'ETC', XXMR: 'XMR', XZEC: 'ZEC' };
  function coinOf(s) {
    s = String(s || '').trim().toUpperCase(); var m = /^([A-Z0-9]{1,15})[-\/_: ]([A-Z]{3,5})$/.exec(s) || /^([A-Z0-9]{2,12}?)(Z?USD|USDT|USDC|BUSD|FDUSD|TUSD|DAI|ZEUR|EUR|ZGBP|GBP|XXBT|XBT|BTC|XETH|ETH)$/.exec(s);
    var b = m ? m[1] : s, q = m ? m[2] : ''; return { sym: KRAK[b] || b, quote: KRAK[q] || q, pair: !!m };
  }
  function isOption(sym, text) { return /^[-. ]?[A-Z]{1,6}\d{0,1}\s*\d{6}[CP]\d+(\.\d+)?$/.test(sym) || /\b\d{1,2}\/\d{1,2}\/\d{2,4}\b.*\b(call|put|c|p)\b/i.test(sym) || /\b(call|put)\b.*\$?\d/i.test(text || '') && /\d{1,2}\/\d{1,2}\/\d{2,4}|exp|\$\d/i.test(text); }
  /* an Interactive Brokers statement holds many tables in one file: keep the trades */
  function ibSections(rows) {
    var t = [], cur = null, lv = rows.some(function (x) { return x[0] === 'Trades' && x[1] === 'Data' && x[2] === 'Order'; }) ? { Order: 1 } : { Trade: 1, Execution: 1 };
    rows.forEach(function (x) { if (x[0] !== 'Trades') return; if (x[1] === 'Header') { cur = { head: x.slice(2), rows: [] }; t.push(cur); } else if (x[1] === 'Data' && cur && lv[x[2]]) cur.rows.push(x.slice(2)); });
    return t.filter(function (x) { return x.rows.length; });
  }
  /* the best guess at which column is which; the page shows it and lets him change it */
  function guess(head, rows, comma) {
    var S = rows.slice(0, 400), map = {}, used = {}, share = function (i, f) { var n = 0, k = 0; S.forEach(function (x) { if (x[i]) { n++; if (f(x[i], x)) k++; } }); return n ? k / n : 0; };
    var test = {
      date: function (v) { return !!when(v, 'mdy') || !!when(v, 'dmy'); }, symbol: function (v) { return /^[-A-Z0-9.\/_: ]{1,24}$/i.test(v) && !/^\d+(\.\d+)?$/.test(v); },
      side: function (v) { var s = sideOf(v); return !!s && s.k.length === 1; }, qty: function (v) { return num(v, comma) != null && !when(v, 'mdy'); }, price: function (v) { return num(v, comma) != null && !when(v, 'mdy'); }, amount: function (v) { return num(v, comma) != null; }
    };
    ['date', 'side', 'price', 'qty', 'symbol', 'amount', 'status', 'kind', 'cur', 'acct', 'id', 'time'].forEach(function (k) {
      var b = -1, bs = 0; head.forEach(function (h, i) { if (used[i] && k !== 'id') return; var s = roleScore(h, k); if (!s) return; if (test[k]) { var z = share(i, test[k]); if (z < (k === 'side' ? 0.08 : 0.3)) return; s += z * (k === 'side' ? 0.9 : 0.5); } if (k === 'time' && share(i, function (v) { return /^\d{1,2}:\d{2}/.test(v); }) < 0.5) return; if (s > bs) { bs = s; b = i; } });
      if (b >= 0) { map[k] = b; used[b] = 1; }
    });
    map.fees = head.map(function (h, i) { return isFee(h) && !used[i] && share(i, function (v) { return num(v, comma) != null; }) > 0.3 ? i : -1; }).filter(function (i) { return i >= 0; });
    return map;
  }
  function dateOrder(rows, i) { var a = 0, b = 0; rows.forEach(function (x) { var m = /^(\d{1,2})[-\/.](\d{1,2})[-\/.]\d{2,4}/.exec(x[i] || ''); if (!m) return; if (+m[1] > 12) a++; if (+m[2] > 12) b++; }); return a && !b ? 'dmy' : 'mdy'; }
  /* text -> {head, rows, map, kind, order, comma, sure}. Nothing is thrown: a file that can't be read says why in `bad` */
  function open(text, name) {
    var z = rowsOf(text), rows = z.rows, ib = ibSections(rows), head, body, T;
    if (!rows.length) return { bad: 'The file is empty.' };
    if (/^PK\u0003|^%PDF|^\u00d0\u00cf/.test(String(text).slice(0, 8))) return { bad: 'This is not a CSV file. In your broker, pick CSV when you download the history.' };
    if (ib.length) { T = ib; } else {
      var h = headerRow(rows);
      if (h < 0) return { bad: null, head: rows[0].map(function (_, i) { return 'Column ' + (i + 1); }), rows: rows, map: { fees: [] }, order: 'mdy', comma: false, kind: 'stock', by: z.by, sure: false };
      head = rows[h]; body = rows.slice(h + 1).filter(function (x) { return x.length >= Math.min(4, head.length) && x.filter(Boolean).length >= 3; }); T = [{ head: head, rows: body }];
    }
    var A = T[0], comma = z.by !== ',' && A.rows.slice(0, 200).filter(function (x) { return x.some(function (c) { return /^-?[\d.]*\d,\d+$/.test(c); }); }).length > A.rows.slice(0, 200).length / 3, map = guess(A.head, A.rows, comma);
    var txt = (name || '') + ' ' + A.head.join(' '), pair = map.symbol != null ? A.rows.slice(0, 200).filter(function (x) { var c = coinOf(x[map.symbol]); return c.pair && (DOLLARS[c.quote] || c.quote === 'BTC' || c.quote === 'ETH') && /[-\/_]|USD[TC]?$|ZUSD$/.test(x[map.symbol]); }).length / Math.max(1, Math.min(200, A.rows.length)) : 0;
    return { head: A.head, rows: A.rows, more: T.slice(1), map: map, order: map.date != null ? dateOrder(A.rows, map.date) : 'mdy', comma: comma, by: z.by, kind: pair > 0.5 || /coinbase|binance|kraken|gemini|crypto|quantity transacted|bybit|kucoin|okx/i.test(txt) ? 'coin' : 'stock', sure: ['date', 'symbol', 'qty'].every(function (k) { return map[k] != null; }) && (map.price != null || map.amount != null) };
  }
  /* an opened file -> single buys and sells. left: {why: lines} for every line that is not one */
  function fills(f, name) {
    var out = [], left = {}, seen = {}, warn = [], skip = function (w) { left[w] = (left[w] || 0) + 1; };
    [{ head: f.head, rows: f.rows, map: f.map }].concat((f.more || []).map(function (t) { return { head: t.head, rows: t.rows, map: guess(t.head, t.rows, f.comma) }; })).forEach(function (T) {
      var M = T.map, at = function (x, k) { return M[k] == null ? '' : x[M[k]] || ''; }, L = [];
      T.rows.forEach(function (x, i) {
        var w = when(at(x, 'date'), f.order), qty = num(at(x, 'qty'), f.comma), price = num(at(x, 'price'), f.comma), amt = num(at(x, 'amount'), f.comma), raw = at(x, 'symbol').toUpperCase().trim(), all = x.join(' '), cls = at(x, 'kind').toLowerCase(), st = at(x, 'status').toLowerCase();
        var s = sideOf(at(x, 'side')), coin = f.kind === 'coin' || /crypto|coin/.test(cls), c, sym = raw.replace(/\*+$/, ''), cur = at(x, 'cur').toUpperCase();
        if (!w) return skip('no date');
        if (M.time != null && /\d:\d/.test(x[M.time] || '')) w.t = (when(w.d + ' ' + x[M.time]) || w).t;
        if (st && /cancel|reject|expire|pending|working|failed|open|new|queued/.test(st) && !/fill/.test(st)) return skip('orders that were not filled');
        if (M.side != null && s && s.k.length > 1 && s.k !== 'split') return skip(s.k === 'option' ? 'options' : s.k);
        if (/option/.test(cls) || isOption(sym, all) && !coin) return skip('options');
        if (/forex|future|cfd|bond/.test(cls)) return skip('currencies, futures or bonds');
        if (M.side != null && !s) return skip('lines that are neither a buy nor a sale');
        if (!sym) return skip('no symbol');
        if (!qty) return skip('no quantity');
        var k = s ? s.k : qty < 0 ? 'S' : 'B', q = Math.abs(qty);
        if (coin) { c = coinOf(sym); if (c.pair && !DOLLARS[c.quote]) return skip('coins not traded against the dollar'); sym = c.sym; if (c.pair && DOLLARS[c.quote]) cur = ''; }
        if (cur && !DOLLARS[cur] && /^[A-Z]{3,5}$/.test(cur)) return skip('trades in ' + cur);
        if (coin && DOLLARS[sym]) return skip('money or coins moved');
        if (CASHY[sym] && !coin) return skip('cash funds');
        if (!coin && /^[0-9A-Z]{8}\d$/.test(sym) && /\d.*\d/.test(sym)) return skip('no ticker, only a security number');
        sym = sym.replace(/[\/ ]/g, '.').replace(/[^A-Z0-9.\-]/g, ''); if (!/^[A-Z0-9][A-Z0-9.\-]{0,19}$/.test(sym)) return skip('no symbol');
        if (k === 'split') { if (qty < 0) { warn.push('A split of ' + sym + ' on ' + w.d + ' took shares away: check that trade by hand.'); return skip('splits that take shares away'); } k = 'X'; price = 0; }
        else { if (!price && amt) price = Math.abs(amt) / q; if (!price) return skip('no price'); price = Math.abs(price); }
        var fee = sum((M.fees || []).map(function (j) { return Math.abs(num(x[j], f.comma) || 0); })), ac = at(x, 'acct'), id0 = at(x, 'id');
        L.push({ n: i, d: w.d, t: w.t, sym: sym, coin: coin, s: k, short: !!(s && s.short), cover: !!(s && s.cover), q: r(q, 10), p: r(price, 10), f: k === 'X' ? 0 : r(fee, 6), ac: ac ? (name || 'Account') + ' \u2026' + ac.replace(/\W/g, '').slice(-4) : name || '', ref: id0 && id0.length > 5 ? id0 : '' });
      });
      /* newest first in most files: turn them round so that lines of one day stay in order */
      if (L.length > 1 && (L[0].d + L[0].t) > (L[L.length - 1].d + L[L.length - 1].t)) L.reverse();
      L.forEach(function (x) { var key = [x.ac, x.ref, x.d, x.t, x.sym, x.s, x.q, x.p].join('|'), n = seen[key] = (seen[key] || 0) + 1; x.i = hash(key + '|' + n); delete x.ref; out.push(x); });
    });
    return { fills: out, left: left, warn: warn };
  }

  /* ---------- 2. from single buys and sells to trades ---------- */
  function near0(pos, peak, coin) { return Math.abs(pos) <= Math.max(1e-9, peak * (coin ? 0.005 : 1e-5)); }
  function byTime(a, b) { return a.d < b.d ? -1 : a.d > b.d ? 1 : a.t && b.t && a.t !== b.t ? (a.t < b.t ? -1 : 1) : 0; }
  /* one symbol in one account, in time order -> trades; sales of shares bought before the file began come back as `orphans` */
  function trips(list) {
    var L = list.map(function (x, i) { return [x, i]; }).sort(function (a, b) { return byTime(a[0], b[0]) || a[1] - b[1]; }).map(function (x) { return x[0]; }), out = [], orphans = [], cur = null, pos = 0, peak = 0, i, x, j;
    for (i = 0; i < L.length; i++) {
      x = L[i];
      /* a day without times: a sale listed before the buy it closes waits for it */
      if (x.s === 'S' && !x.short && pos <= 1e-9 && !x.t) { for (j = i + 1; j < L.length && L[j].d === x.d; j++) if (L[j].s === 'B') { L.splice(i, 0, L.splice(j, 1)[0]); x = L[i]; break; } }
      if (x.s === 'X') { if (cur && pos > 0) { cur.fills.push(x); pos += x.q; peak = Math.max(peak, pos); } continue; }
      if (!cur) {
        if (x.s === 'S' && !x.short || x.cover) { orphans.push(x); continue; }
        cur = { sym: x.sym, coin: x.coin, ac: x.ac, dir: x.s === 'B' ? 'LONG' : 'SHORT', fills: [] }; pos = peak = 0; out.push(cur);
      }
      var opens = (x.s === 'B') === (cur.dir === 'LONG');
      if (opens) { cur.fills.push(x); pos += x.q; peak = Math.max(peak, pos); continue; }
      if (x.q > pos && !near0(x.q - pos, peak, x.coin)) { var extra = Object.assign({}, x, { q: r(x.q - pos, 10), f: r(x.f * (x.q - pos) / x.q, 6), i: x.i + 'b' }), part = Object.assign({}, x, { q: r(pos, 10), f: r(x.f * pos / x.q, 6) }); cur.fills.push(part); cur = null; pos = 0; if (x.short || extra.s === 'B' && !x.cover) L.splice(i + 1, 0, Object.assign(extra, { cover: false })); else orphans.push(extra); continue; }
      cur.fills.push(x); pos -= x.q; if (near0(pos, peak, x.coin)) { cur = null; pos = 0; }
    }
    return { trades: out, orphans: orphans };
  }
  var KEEP = ['thesis', 'lesson', 'setup', 'tags', 'rating', 'mistakes', 'signals_used', 'stop', 'target', 'said', 'exit_reason', 'created_at'];
  /* new lines joined with what is already in the journal. Loading the same file twice changes nothing; a longer file fills in what was missing.
     existing: stored trades -> {put: [trades to store], drop: [ids], added, grown, same, typed, orphans} */
  function merge(existing, fresh) {
    var G = {}, key = function (ac, sym, coin) { return (ac || '') + '|' + sym + '|' + (coin ? 1 : 0); }, have = {}, old = {}, res = { put: [], drop: [], added: 0, grown: 0, same: 0, typed: 0, orphans: [], known: 0 };
    existing.forEach(function (t) { if (t.source !== 'file') return; var k = key(t.account, t.ticker, t.kind === 'coin'); (old[k] = old[k] || []).push(t); (t.fills || []).forEach(function (f) { have[String(f.i).replace(/b+$/, '')] = 1; }); });
    fresh.forEach(function (x) { if (have[x.i]) { res.known++; return; } var k = key(x.ac, x.sym, x.coin); (G[k] = G[k] || []).push(x); });
    Object.keys(G).forEach(function (k) {
      var was = old[k] || [], back = {}, L = G[k].slice();
      was.forEach(function (t) { (t.fills || []).forEach(function (f) { var b = String(f.i).replace(/b+$/, ''), h = back[b]; if (h) { h.q = r(h.q + f.q, 10); h.f = r(h.f + (f.f || 0), 6); return; } h = back[b] = { d: f.d, t: f.t || '', sym: t.ticker, coin: t.kind === 'coin', s: f.s, short: t.direction === 'SHORT' && f.s === 'S', cover: false, q: f.q, p: f.p, f: f.f || 0, ac: t.account || '', i: b }; L.push(h); }); });
      var z = trips(L), left = was.slice(); res.orphans = res.orphans.concat(z.orphans);
      z.trades.forEach(function (c) {
        var ids = {}, best = null, bn = 0; c.fills.forEach(function (f) { ids[String(f.i).replace(/b+$/, '')] = 1; });
        left.forEach(function (t) { var n = (t.fills || []).filter(function (f) { return ids[String(f.i).replace(/b+$/, '')]; }).length; if (n > bn) { bn = n; best = t; } });
        var t = { id: best ? best.id : 'f_' + hash(k + '|' + c.fills[0].i), ticker: c.sym, kind: c.coin ? 'coin' : 'stock', direction: c.dir, source: 'file', account: c.ac, fills: c.fills.map(slim) };
        if (best) { left.splice(left.indexOf(best), 1); KEEP.forEach(function (f) { if (best[f] != null) t[f] = best[f]; }); if (JSON.stringify(t.fills) === JSON.stringify((best.fills || []).map(slim))) { res.same++; return; } res.grown++; }
        else {
          var m = existing.filter(function (e) { return e.source !== 'file' && res.drop.indexOf(e.id) < 0 && e.ticker === c.sym && (e.direction || 'LONG') === c.dir && Math.abs(days(e.entry_date, c.fills[0].d)) <= 1 && Math.abs(e.entry_price / (derive(t).entry || 1) - 1) < 0.03; })[0];
          if (m) { KEEP.forEach(function (f) { if (m[f] != null) t[f] = m[f]; }); res.drop.push(m.id); res.typed++; } else res.added++;
        }
        res.put.push(t);
      });
      left.forEach(function (t) { res.drop.push(t.id); });
    });
    return res;
  }
  function slim(f) { var o = { i: f.i, d: f.d, s: f.s, q: f.q, p: f.p, f: f.f || 0 }; if (f.t) o.t = f.t; return o; }

  /* the single buys and sells of any stored trade, those typed before this version among them */
  function legs(t) {
    if (t.fills && t.fills.length) return t.fills;
    var long = t.direction !== 'SHORT', q = t.n_shares || (t.size_usd && t.entry_price ? t.size_usd / t.entry_price : 0), L = [{ i: 'in', d: t.entry_date, s: long ? 'B' : 'S', q: q, p: t.entry_price, f: 0 }];
    if (t.status === 'CLOSED' && t.exit_price) L.push({ i: 'out', d: t.exit_date, s: long ? 'S' : 'B', q: q, p: t.exit_price, f: 0 });
    return L;
  }
  /* everything about one trade that needs no market price. Shares are in the units after any split inside the trade. */
  function derive(t) {
    var long = t.direction !== 'SHORT', sg = long ? 1 : -1, coin = t.kind === 'coin', L = legs(t).map(function (f) { return { i: f.i, d: f.d, t: f.t || '', s: f.s, q: +f.q || 0, p: +f.p || 0, f: +f.f || 0 }; }), pos = 0, i, j, k;
    for (i = 0; i < L.length; i++) { if (L[i].s === 'X') { if (pos > 0) { k = (pos + L[i].q) / pos; for (j = 0; j < i; j++) if (L[j].s !== 'X') { L[j].q *= k; L[j].p /= k; } pos *= k; } } else pos += ((L[i].s === 'B') === long ? 1 : -1) * L[i].q; }
    L = L.filter(function (f) { return f.s !== 'X'; });
    var held = 0, basis = 0, feeIn = 0, bought = 0, qIn = 0, qOut = 0, got = 0, gross = 0, fees = 0, peak = 0, peakQ = 0, real = [], adds = 0, down = 0, last = null, doneFees = 0;
    L.forEach(function (f) {
      fees += f.f;
      if ((f.s === 'B') === long) { if (held > 0) { adds++; if (sg * (f.p - basis / held) < 0) down++; } held += f.q; basis += f.q * f.p; feeIn += f.f; bought += f.q * f.p; qIn += f.q; peak = Math.max(peak, basis); peakQ = Math.max(peakQ, held); return; }
      var q = Math.min(f.q, held) || 0, part = held > 0 ? q / held : 0, g = sg * (q * f.p - part * basis), fe = part * feeIn + f.f; gross += g; qOut += q; got += q * f.p; doneFees += fe; real.push({ d: f.d, v: r(g - fe, 6), q: q, p: f.p }); basis -= part * basis; feeIn -= part * feeIn; held -= q; last = f.d;
      if (near0(held, peakQ, coin)) { held = 0; basis = 0; real[real.length - 1].v = r(real[real.length - 1].v - feeIn, 6); doneFees += feeIn; feeIn = 0; }
    });
    var closed = held === 0 && qOut > 0, net = gross - doneFees, d0 = L.length ? L[0].d : t.entry_date;
    return { closed: closed, long: long, held: held, avg: held > 0 ? basis / held : null, basis: basis, feesLeft: feeIn, entry: qIn ? bought / qIn : null, exit: qOut ? got / qOut : null, bought: bought, peak: peak, qty: qIn, gross: gross, fees: fees, net: net, pct: bought && (qOut || closed) ? 100 * net / (closed ? bought : bought * qOut / qIn) : null, real: real, from: d0, to: closed ? last : null, days: closed ? days(d0, last) : null, adds: adds, down: down, legs: L };
  }

  /* ---------- 3. prices: [[date, open, high, low, close], ...] oldest first ---------- */
  function bars(doc) { return ((doc && doc.bars) || []).map(function (b) { var d = typeof b.date === 'string' ? b.date.slice(0, 10) : ok(b.time) ? iso(b.time < 1e11 ? b.time * 1000 : b.time) : typeof b.time === 'string' ? b.time.slice(0, 10) : ok(b.t) ? iso(b.t < 1e11 ? b.t * 1000 : b.t) : null, c = +(b.close != null ? b.close : b.c), o = +(b.open != null ? b.open : b.o), h = +(b.high != null ? b.high : b.h), l = +(b.low != null ? b.low : b.l); return d && c > 0 ? [d, o > 0 ? o : c, h > 0 ? h : c, l > 0 ? l : c, c] : null; }).filter(Boolean).sort(function (a, b) { return a[0] < b[0] ? -1 : 1; }); }
  /* the last bar on or before a day, -1 when the prices start later */
  function at(B, d) { var a = 0, z = B.length - 1, k = -1; while (a <= z) { var m = (a + z) >> 1; if (B[m][0] <= d) { k = m; a = m + 1; } else z = m - 1; } return k; }
  var SPLITS = [1.25, 1.5, 2, 2.5, 3, 4, 5, 6, 7, 8, 10, 12, 15, 20, 25, 30, 40, 50, 60, 80, 100];
  /* a price paid before a later split is higher than today's history says: by how much. 1 = none; null = never traded there */
  function factor(B, d, p) {
    var k = at(B, d); if (k < 0 || days(B[k][0], d) > 5) return 1;
    var lo = B[k][3] * 0.985, hi = B[k][2] * 1.015; if (p >= lo && p <= hi) return 1;
    for (var i = 0; i < SPLITS.length; i++) { if (p / SPLITS[i] >= lo && p / SPLITS[i] <= hi) return SPLITS[i]; if (p * SPLITS[i] >= lo && p * SPLITS[i] <= hi) return 1 / SPLITS[i]; }
    return null;
  }
  /* one trade beside its own prices and the same dollars in the S&P 500 */
  function beside(t, x, B, spy) {
    var o = { spx: null, spxPct: null, price: null, value: null, open: 0, openPct: null, all: x.net, allPct: x.pct, worst: null, best: null, odd: [], split: 1 }, sg = x.long ? 1 : -1, L = x.legs, i, k;
    if (spy && spy.length && at(spy, x.from) >= 0) {
      var sh = 0, ba = 0, held = 0, gain = 0, put = 0; L.forEach(function (f) { var c = spy[at(spy, f.d)][4]; if ((f.s === 'B') === x.long) { sh += f.q * f.p / c; ba += f.q * f.p; held += f.q; put += f.q * f.p; } else if (held > 0) { var p = Math.min(1, f.q / held); gain += p * (sh * c - ba); sh -= p * sh; ba -= p * ba; held -= p * held; } });
      if (!x.closed) gain += sh * spy[spy.length - 1][4] - ba; o.spx = gain; o.spxPct = put ? 100 * gain / put : null;
    }
    if (!B || !B.length) return o;
    var F = L.map(function (f) { return factor(B, f.d, f.p); }); F.forEach(function (v, j) { if (v == null) o.odd.push(L[j].d); });
    var fx = function (j) { return F[j] || (j ? fx(j - 1) : 1); }, held2 = 0, cost2 = 0, a = at(B, x.from), last = B.length - 1, z = x.closed ? at(B, x.to) : last, n = 0; o.split = fx(0);
    if (!x.closed && x.held > 0) { o.price = B[last][4]; o.priceDay = B[last][0]; var q = 0; L.forEach(function (f, j) { var w = (f.s === 'B') === x.long ? 1 : -1; q += w * f.q * fx(j); }); o.shares = q; o.value = q * o.price; o.open = sg * (o.value - x.basis) - x.feesLeft; o.openPct = x.basis ? 100 * o.open / x.basis : null; o.all = x.net + o.open; o.allPct = x.bought ? 100 * o.all / x.bought : null; }
    /* the worst and the best it stood, against the average price paid, from the day after the first buy */
    for (i = Math.max(0, a); i <= z && i >= 0; i++) {
      while (n < L.length && L[n].d <= B[i][0]) { var open = (L[n].s === 'B') === x.long, qq = L[n].q * fx(n); if (open) { held2 += qq; cost2 += qq * L[n].p / fx(n); } else if (held2 > 0) { k = Math.min(1, qq / held2); cost2 -= k * cost2; held2 -= k * held2; if (held2 < 1e-9) break; } n++; }
      if (!(held2 > 1e-9) || i === a) continue; var av = cost2 / held2, lo = sg > 0 ? B[i][3] / av - 1 : 1 - B[i][2] / av, hi = sg > 0 ? B[i][2] / av - 1 : 1 - B[i][3] / av;
      if (o.worst == null || 100 * lo < o.worst) { o.worst = 100 * lo; o.worstDay = B[i][0]; } if (o.best == null || 100 * hi > o.best) { o.best = 100 * hi; o.bestDay = B[i][0]; }
    }
    if (x.closed && z >= 0 && B[z + 20]) { var f1 = fx(L.length - 1), ex = L[L.length - 1].p / f1; o.after = sg * 100 * (B[z + 20][4] / ex - 1); if (spy && at(spy, x.to) >= 0) { var s0 = at(spy, x.to), s1 = at(spy, B[z + 20][0]); o.afterSpx = 100 * (spy[s1][4] / spy[s0][4] - 1); } }
    /* how stretched the price was on the day he bought: against its own 200 days and its year high, known the evening before */
    if (a > 0) { var b0 = B[a][0] === x.from ? a - 1 : a; if (b0 >= 199) { var m = 0; for (i = b0 - 199; i <= b0; i++) m += B[i][4]; o.ma200 = 100 * (B[b0][4] / (m / 200) - 1); } if (b0 >= 60) { var top = 0; for (i = Math.max(0, b0 - 251); i <= b0; i++) top = Math.max(top, B[i][2]); o.offHigh = 100 * (B[b0][4] / top - 1); o.month = 100 * (B[b0][4] / B[Math.max(0, b0 - 21)][4] - 1); } }
    return o;
  }

  /* which of the 64 files of past calls holds a ticker (justhodl-outcome-checker by_ticker.py shard()) */
  function shard(n) { var h = 0; for (var i = 0; i < n.length; i++) h = (h * 33 + n.charCodeAt(i)) % 65521; return ('0' + h % 64).slice(-2); }

  /* ---------- 4. results. T: [{t, x: derive, b: beside}] ---------- */
  function net(z) { return z.x.net; }
  function daily(T) { var m = {}; T.forEach(function (z) { z.x.real.forEach(function (e) { m[e.d] = m[e.d] || { v: 0, n: 0, l: [] }; m[e.d].v += e.v; m[e.d].n++; if (m[e.d].l.indexOf(z) < 0) m[e.d].l.push(z); }); }); return m; }
  function drawdown(V) { var top = 0, s = 0, worst = 0, a = 0, from = 0, to = 0; V.forEach(function (v, i) { s += v; if (s > top) { top = s; a = i + 1; } if (top - s > worst) { worst = top - s; from = a; to = i; } }); return { worst: worst, from: from, to: to }; }
  function runs(V) { var w = 0, l = 0, bw = 0, bl = 0; V.forEach(function (v) { if (v > 0) { w++; l = 0; } else if (v < 0) { l++; w = 0; } else { w = l = 0; } bw = Math.max(bw, w); bl = Math.max(bl, l); }); return { win: bw, lose: bl, now: w || -l }; }
  function flat(z) { return Math.abs(z.x.net) < Math.max(0.005, z.x.bought * 1e-5); }
  function stats(T) {
    var C = T.filter(function (z) { return z.x.closed; }).sort(function (a, b) { return a.x.to < b.x.to ? -1 : a.x.to > b.x.to ? 1 : 0; }), W = C.filter(function (z) { return !flat(z) && z.x.net > 0; }), L = C.filter(function (z) { return !flat(z) && z.x.net < 0; }), D = daily(T), K = Object.keys(D).sort(), V = K.map(function (k) { return D[k].v; }), dd = drawdown(V), gw = sum(W.map(net)), gl = -sum(L.map(net)), all = sum(V), P = C.map(function (z) { return z.x.pct; }), B = C.filter(function (z) { return z.b && z.b.spxPct != null; });
    return { n: T.length, closed: C.length, open: T.length - C.length, wins: W.length, losses: L.length, even: C.length - W.length - L.length, net: all, netClosed: sum(C.map(net)), win: C.length ? 100 * W.length / C.length : null, gain: gw, loss: gl, fees: sum(T.map(function (z) { return z.x.fees; })), gross: sum(C.map(function (z) { return z.x.gross; })), pf: gl > 0 ? gw / gl : null, avg: mean(C.map(net)), avgPct: mean(P), medPct: median(P), avgWin: mean(W.map(net)), avgLoss: mean(L.map(net)), avgWinPct: mean(W.map(function (z) { return z.x.pct; })), avgLossPct: mean(L.map(function (z) { return z.x.pct; })), best: top(C, 1), worst: top(C, -1), daysWin: mean(W.map(function (z) { return z.x.days; })), daysLoss: mean(L.map(function (z) { return z.x.days; })), daysAvg: mean(C.map(function (z) { return z.x.days; })), dd: dd.worst, ddFrom: dd.worst ? K[dd.from] : null, ddTo: dd.worst ? K[dd.to] : null, run: runs(C.map(function (z) { return flat(z) ? 0 : z.x.net; })), dayRun: runs(V), dayKeys: K, dayVals: V, byDay: D, list: C,
      spx: B.length ? sum(B.map(function (z) { return z.b.spx; })) : null, spxPct: mean(B.map(function (z) { return z.b.spxPct; })), edge: B.length ? mean(B.map(function (z) { return z.x.pct - z.b.spxPct; })) : null, beat: B.length ? 100 * B.filter(function (z) { return z.x.net > z.b.spx; }).length / B.length : null, nSpx: B.length, mine: B.length ? sum(B.map(net)) : null };
  }
  function top(C, s) { var b = null; C.forEach(function (z) { if (!b || s * (z.x.net - b.x.net) > 0) b = z; }); return b; }
  /* rows for any way of cutting the trades; f gives one name or several */
  function groups(T, f) { var m = {}, o = []; T.forEach(function (z) { var k = f(z); (Array.isArray(k) ? k : [k]).forEach(function (n) { if (n == null || n === '') return; if (!m[n]) { m[n] = []; o.push(n); } m[n].push(z); }); }); return o.map(function (n) { var s = stats(m[n]); return { name: n, n: m[n].length, closed: s.closed, win: s.win, net: s.net, avgPct: s.avgPct, edge: s.edge, pf: s.pf, days: s.daysAvg, bought: sum(m[n].map(function (z) { return z.x.bought; })), T: m[n] }; }); }
  function periods(T, size) { var D = daily(T), m = {}; Object.keys(D).sort().forEach(function (d) { var k = size === 'day' ? d : size === 'week' ? iso(ms(d) - ((new Date(ms(d)).getUTCDay() + 6) % 7) * DAY) : size === 'month' ? d.slice(0, 7) : size === 'quarter' ? d.slice(0, 4) + ' Q' + Math.ceil(+d.slice(5, 7) / 3) : d.slice(0, 4), p = m[k] = m[k] || { k: k, v: 0, n: 0, lo: 0, hi: 0 }; p.v += D[d].v; p.n += D[d].n; p.lo = Math.min(p.lo, p.v); p.hi = Math.max(p.hi, p.v); }); return Object.keys(m).sort().map(function (k) { return m[k]; }); }
  /* could this come from luck? the closed trades drawn again at random, 2,000 times */
  function luck(P, seed) { if (P.length < 5) return null; var R = rng(seed || 7), n = P.length, k = 0, A = []; for (var i = 0; i < 2000; i++) { var s = 0; for (var j = 0; j < n; j++) s += P[(R() * n) | 0]; s /= n; A.push(s); if (s > 0) k++; } A.sort(function (a, b) { return a - b; }); var v = sd(P), m = mean(P); return { up: 100 * k / 2000, lo: quant(A, 0.05), hi: quant(A, 0.95), need: m && v ? Math.ceil(Math.pow(1.96 * v / m, 2)) : null }; }
  /* the same results in another order: how deep the falls could have been, and where the next year of such trades could end */
  function orders(V, seed) {
    if (V.length < 8) return null; var R = rng(seed || 11), n = V.length, DD = [], real = drawdown(V).worst, E = [], Q = [], i, j, k, s, A, run, hit = 0;
    for (i = 0; i < 2000; i++) { A = V.slice(); for (j = n - 1; j > 0; j--) { k = (R() * (j + 1)) | 0; s = A[j]; A[j] = A[k]; A[k] = s; } s = drawdown(A).worst; DD.push(s); if (s > real) hit++; if (i < 400) { run = [0]; s = 0; for (j = 0; j < n; j++) { s += V[(R() * n) | 0]; run.push(s); } E.push(run); } }
    DD.sort(function (a, b) { return a - b; }); for (j = 0; j <= n; j++) { var c = E.map(function (e) { return e[j]; }).sort(function (a, b) { return a - b; }); Q.push([quant(c, 0.05), quant(c, 0.25), quant(c, 0.5), quant(c, 0.75), quant(c, 0.95)]); }
    return { real: real, typical: quant(DD, 0.5), calm: quant(DD, 0.05), bad: quant(DD, 0.95), share: 100 * hit / 2000, all: DD, fan: Q, lose: 100 * E.filter(function (e) { return e[n] < 0; }).length / E.length };
  }
  /* what a fixed stop would have made of the same trades: [[stop %, dollars, trades stopped], ...], the trades as they were first */
  function stops(T, px) {
    var C = T.filter(function (z) { return z.x.closed && px[z.key] && z.b && !z.b.odd.length; }); if (C.length < 5) return null;
    var one = function (z, s) { var B = px[z.key], f = z.b.split || 1, e = z.x.entry / f, sg = z.x.long ? 1 : -1, a = at(B, z.x.from), b = at(B, z.x.to), pc = z.x.net / z.x.bought, cut = 0; if (s && a >= 0) { var line = e * (1 - sg * s / 100); for (var i = a + 1; i <= b; i++) { if (sg > 0 ? B[i][3] <= line : B[i][2] >= line) { var p = sg > 0 ? Math.min(B[i][1], line) : Math.max(B[i][1], line); pc = sg * (p / e - 1) - z.x.fees / z.x.bought; cut = 1; break; } } } return [pc * z.x.bought, cut]; };
    return { n: C.length, rows: [0, 3, 5, 7, 10, 15, 20, 25, 30].map(function (s) { var A = C.map(function (z) { return one(z, s); }); return [s, sum(A.map(function (x) { return x[0]; })), sum(A.map(function (x) { return x[1]; })), drawdown(A.map(function (x) { return x[0]; })).worst]; }) };
  }
  function scale(v, pts) { if (!ok(v)) return null; if (v <= pts[0][0]) return pts[0][1]; for (var i = 1; i < pts.length; i++) if (v <= pts[i][0]) return pts[i - 1][1] + (pts[i][1] - pts[i - 1][1]) * (v - pts[i - 1][0]) / (pts[i][0] - pts[i - 1][0]); return pts[pts.length - 1][1]; }
  /* five parts of 20 points each, from ten closed trades on */
  function score(T) {
    var s = stats(T); if (s.closed < 10) return { need: 10 - s.closed, n: s.closed };
    var per = s.avgLoss ? s.avg / -s.avgLoss : s.avg > 0 ? 1 : 0, rec = s.dd > 0 ? s.net / s.dd : s.net > 0 ? 5 : 0, one = s.net > 0 ? (s.netClosed - Math.max(0, s.best.x.net)) / s.netClosed : 0;
    var P = [
      { id: 'pf', name: 'Money made against money lost', v: s.pf, pts: s.pf == null ? 20 : scale(s.pf, [[0.5, 0], [1, 6], [1.5, 12], [2, 16], [3, 20]]) },
      { id: 'spx', name: 'Against the S&P 500 over the same days', v: s.edge, pts: s.edge == null ? null : scale(s.edge, [[-3, 0], [0, 9], [2, 15], [5, 20]]) },
      { id: 'per', name: 'An average trade against an average loss', v: per, pts: scale(per, [[-0.3, 0], [0, 7], [0.2, 13], [0.5, 20]]) },
      { id: 'fall', name: 'Profit against the deepest fall', v: rec, pts: scale(rec, [[-1, 0], [0, 5], [1, 10], [3, 20]]) },
      { id: 'one', name: 'Profit left without the best trade', v: 100 * one, pts: scale(one, [[0, 0], [0.5, 12], [0.8, 20]]) }];
    var k = P.filter(function (p) { return p.pts != null; }); return { n: s.closed, parts: P, total: Math.round(20 * k.length ? sum(k.map(function (p) { return p.pts; })) * 5 / k.length : 0) };
  }
  function scoreLine(T) { var C = stats(T).list, o = []; for (var i = 10; i <= C.length; i++) o.push([C[i - 1].x.to, score(C.slice(0, i)).total]); return o; }

  /* habits: two sets of his own trades side by side. Nothing is said before four trades stand on each side */
  function side(A) { var s = stats(A); return { n: A.length, win: s.win, pct: s.avgPct, med: s.medPct, net: s.net, edge: s.edge, days: s.daysAvg }; }
  function habits(T) {
    var C = stats(T).list, o = [], cut = function (id, name, la, lb, f, why) { var A = [], B = []; C.forEach(function (z, i) { var v = f(z, i); if (v === true) A.push(z); else if (v === false) B.push(z); }); o.push({ id: id, name: name, a: la, b: lb, A: side(A), B: side(B), ok: A.length >= 4 && B.length >= 4, why: why }); };
    var size = median(C.map(function (z) { return z.x.bought; }));
    cut('stop', 'Planning a stop', 'With a stop', 'Without one', function (z) { return !!z.t.stop; }, 'A stop is the price at which you planned to get out.');
    cut('down', 'Buying more on the way down', 'Bought more below your average', 'Did not', function (z) { return z.x.down > 0; }, 'Buying more after a fall lowers the average price and raises what is at risk.');
    cut('big', 'Size', 'Larger than your usual size', 'Your usual size or smaller', function (z) { return size ? z.x.bought > size * 1.25 : null; }, 'Usual means the middle one of all your trades.');
    cut('after', 'Trading after a loss', 'Started within 3 days after a loss', 'The rest', function (z) { return C.some(function (y) { var g = days(y.x.to, z.x.from); return y !== z && y.x.net < 0 && g >= 0 && g <= 3; }); }, 'A quick trade after a loss is often an attempt to win it back.');
    cut('high', 'Buying near the top of the year', 'Within 5% of the year\u2019s high', 'Further below it', function (z) { return z.b && z.b.offHigh != null && z.x.long ? z.b.offHigh > -5 : null; }, 'The close of the evening before you bought, against the highest price of the year before it.');
    cut('trend', 'Buying above the 200-day average', 'Above it', 'Below it', function (z) { return z.b && z.b.ma200 != null && z.x.long ? z.b.ma200 >= 0 : null; }, 'The 200-day average is the usual line between a rising and a falling price.');
    cut('jump', 'Buying after a jump', 'Up 15% or more in the month before', 'Not', function (z) { return z.b && z.b.month != null && z.x.long ? z.b.month >= 15 : null; }, 'Buying after a large rise is chasing.');
    cut('risk', 'The market\u2019s mood', 'Bought while the call was risk on', 'Bought while it was risk off', function (z) { return z.risk == null || !z.x.long ? null : z.risk === 1; }, 'JustHodl\u2019s Risk on, risk off call on the day you bought.');
    cut('short', 'Holding time', 'A week or less', 'Longer', function (z) { return z.x.days <= 7; }, '');
    return o;
  }
  return { shard: shard, open: open, fills: fills, merge: merge, trips: trips, derive: derive, legs: legs, bars: bars, at: at, factor: factor, beside: beside, stats: stats, groups: groups, periods: periods, daily: daily, luck: luck, orders: orders, stops: stops, score: score, scoreLine: scoreLine, habits: habits, drawdown: drawdown, sideOf: sideOf, when: when, num: num, coinOf: coinOf, rowsOf: rowsOf, guess: guess, hash: hash, days: days, iso: iso, ms: ms, mean: mean, median: median, sum: sum, sd: sd, quant: quant, scale: scale, KEEP: KEEP };
});
