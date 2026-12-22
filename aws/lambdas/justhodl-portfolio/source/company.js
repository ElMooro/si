'use strict';
/* What MSTR, BMNR and BTBT own and owe, read from their own SEC filings. Pure parsing here; index.js does the fetching.

   Each company starts from an anchor: the last quarterly report, read by hand on 2026-12-22 with its accession number. Newer 8-Ks move the
   parts they state (coins, cash, shares sold, preferred stock bought back). A quarterly report newer than the anchor moves what the parsers
   can find in it and raises `check`, so the page says the debts have not been re-read yet. Nothing is filled in by guess. */
const M = 1e6, B = 1e9;
const CIK = { MSTR: 1050446, BMNR: 1829311, BTBT: 1710350 };

const ANCHOR = {
  MSTR: {
    name: 'Strategy', quarter: '2026-09-30', filed: '2026-11-02', acc: '0001050446-26-000060', since: '2020-08-11', sinceAcc: '0001193125-20-215604',
    changed: 'Bought its first bitcoin on August 11, 2020. Before that it was a software company, so older prices say nothing about it now.',
    // liquidation preference 14,109,839 thousand; debt 6,715,414 thousand; class A 402,714,357 + class B 19,640,250 on Oct 25
    shares: 422354607, sharesOn: '2026-10-25', prefBase: 14109839000, prefOn: '2026-09-30', debt: 6715414000,
    yearly: 1300 * M, yearlyNote: 'preferred dividends and interest of about $1.3 billion a year (12% on STRC, 8% to 10% on the others, about $35 million of bond interest)',
    growth: 0.45,                                   // share count growth over the last year
  },
  BMNR: {
    name: 'Bitmine Immersion', quarter: '2026-08-31', filed: '2026-11-10', acc: '0001628280-26-072846', since: '2025-06-30', sinceAcc: '0001683168-25-004802',
    changed: 'Became an ether treasury on June 30, 2025. Before that it was a tiny bitcoin miner, so older prices say nothing about it now.',
    shares: 626451021, sharesOn: '2026-11-04', pref: 350 * M, debt: 0,
    yearly: 305 * M + 33 * M - 206 * M, yearlyNote: 'cash used in operations of $305 million last fiscal year plus $33 million of preferred dividends, less about $206 million a year of staking income',
    growth: 0.63,
  },
  BTBT: {
    name: 'Bit Digital', quarter: '2026-09-30', filed: '2026-11-12', acc: '0001213900-26-118350', since: '2025-06-25', sinceAcc: '0001213900-25-057847',
    changed: 'Switched from bitcoin mining to an ether treasury on June 25, 2025, and listed its data center arm WhiteFiber (WYFI) in August 2025.',
    shares: 361075850, sharesOn: '2026-11-05', pref: 11 * M, debt: 150 * M, lent: 100 * M, lentNote: '$100 million lent to WhiteFiber, due in the second quarter of 2027',
    coins: 97998, coinsOn: '2026-12-05', wyfi: 27043750, cash: 5 * M, cashOn: '2026-09-30',
    yearly: 35 * M, yearlyNote: 'about $35 million a year of parent company costs and note interest, my estimate because the filing mixes them with WhiteFiber’s',
    yearlyGuess: true, growth: 0.12,
    warn: { text: 'Nasdaq told Bit Digital on November 30, 2026 that its price is under the $1 minimum. It has until June 1, 2027 to get back above $1, and a reverse split is one way it may do so.', from: '2026-11-30', to: '2027-06-01', acc: '0001213900-26-126026' },
  },
};

const num = (s) => { const v = Number(String(s).replace(/,/g, '')); return Number.isFinite(v) ? v : null; };
const flat = (t) => String(t || '').replace(/\u00a0/g, ' ').replace(/\s+/g, ' ');
const MON = { january: 1, february: 2, march: 3, april: 4, may: 5, june: 6, july: 7, august: 8, september: 9, october: 10, november: 11, december: 12 };
function day(s) { const m = /([A-Za-z]+) (\d{1,2}), (\d{4})/.exec(s || ''); return m && MON[m[1].toLowerCase()] ? `${m[3]}-${String(MON[m[1].toLowerCase()]).padStart(2, '0')}-${m[2].padStart(2, '0')}` : null; }
const usd = (n, u) => num(n) * (/b/i.test(u) ? B : M);

/* Strategy's weekly 8-K */
function parseMSTR(text) {
  const t = flat(text), o = {}; let m = /During Period ([A-Za-z]+ \d{1,2}, \d{4}) to ([A-Za-z]+ \d{1,2}, \d{4})/.exec(t);
  if (m) { o.from = day(m[1]); o.to = day(m[2]); }
  const cut = t.search(/Repurchase Program Update/i), atm = cut > 0 ? t.slice(0, cut) : t, rep = cut > 0 ? t.slice(cut, cut + 2500) : '';
  if (/ATM Update/i.test(atm)) {
    m = /MSTR Stock(?: \(\d\))* ([\d,]{4,}|-|—)/.exec(atm); if (m) o.sold = num(m[1]) || 0;
    o.prefSold = 0; for (const s of ['STRF', 'STRC', 'STRK', 'STRD', 'STRE']) { m = new RegExp(s + ' Stock(?: \\(\\d\\))* ([\\d,]{3,}) ').exec(atm); if (m) o.prefSold += num(m[1]) * 100; }
  }
  if (rep) {
    m = /MSTR Stock(?: \(\d\))* ([\d,]{4,})/.exec(rep); o.bought = m ? num(m[1]) : 0;
    o.prefBought = 0; for (const s of ['STRF', 'STRC', 'STRK', 'STRD', 'STRE']) { m = new RegExp(s + ' Stock(?: \\(\\d\\))* ([\\d,]{3,}) ').exec(rep); if (m) o.prefBought += num(m[1]) * 100; }
  }
  // the holdings row: ... Average Purchase Price (2) | bought | cost | average | HOLDINGS | $ total | $ average
  m = /Average Purchase Price (?:\(\d\) )?(?:[\d,]+|-|—) (?:\$ )?(?:[\d.,]+|-|—) (?:\$ )?(?:[\d.,]+|-|—) ([\d,]{6,}) \$ ?([\d.]+) \$ ?([\d,]+)/.exec(t);
  if (m) { o.btc = num(m[1]); o.cost = num(m[2]) * B; }
  m = /USD Reserve and USD Cash were \$([\d.]+) (billion|million) and \$([\d.]+) (billion|million)/.exec(t);
  if (m) o.cash = usd(m[1], m[2]) + usd(m[3], m[4]);
  return o;
}
/* Bitmine's weekly press release */
function parseBMNR(text) {
  const t = flat(text), o = {}; let m = /As of ([A-Za-z]+ \d{1,2}, \d{4})[^.]{0,40}, the Company[’']s crypto holdings are comprised of ([\d,]+) ETH/.exec(t);
  if (!m) return o; o.to = day(m[1]); o.eth = num(m[2]); const s = t.slice(m.index, m.index + 700);
  m = /([\d,]+) Bitcoin/.exec(s); if (m) o.btc = num(m[1]);
  o.other = 0; const re = /\$([\d.]+) (million|billion) stake in/g; while ((m = re.exec(s))) o.other += usd(m[1], m[2]);
  m = /other moonshots at cost of \$([\d.]+) (million|billion)/.exec(s); if (m) o.other += usd(m[1], m[2]);
  m = /total cash & marketable securities of \$([\d.]+) (million|billion)/.exec(s); if (m) o.cash = usd(m[1], m[2]);
  return o;
}
/* Bit Digital's releases */
function parseBTBT(text) {
  const t = flat(text), o = {}; let m = /As of ([A-Za-z]+ \d{1,2}, \d{4}), (?:the Company|Bit Digital) held approximately ([\d,.]+) ETH/.exec(t);
  if (m) { o.to = day(m[1]); o.eth = num(m[2]); }
  else { m = /held approximately ([\d,.]+) ETH(?: and ETH-equivalents)? as of ([A-Za-z]+ \d{1,2}, \d{4})/.exec(t); if (m) { o.to = day(m[2]); o.eth = num(m[1]); } }
  m = /held ([\d,]{9,})(?: \([\d.]+%\))? (?:WhiteFiber shares|WYFI shares|shares of WhiteFiber)/.exec(t); if (m) o.wyfi = num(m[1]);
  m = /approximately \$([\d.]+) (million|billion) was held at Bit Digital/.exec(t); if (m) o.cash = usd(m[1], m[2]);
  return o;
}
const PARSE = { MSTR: parseMSTR, BMNR: parseBMNR, BTBT: parseBTBT };
const some = (o) => o && ['btc', 'eth', 'wyfi', 'cash', 'sold', 'prefBought'].some((k) => o[k] != null);

/* recs: [{filed, acc, form, p: parsed}] newest last; facts: {shares:[date, count], quarter:{end, acc, form}}; returns the balance sheet to value */
function sheet(sym, recs, facts, coinList) {
  const a = ANCHOR[sym], o = { s: sym, name: a.name, since: a.since, sinceAcc: a.sinceAcc, changed: a.changed, quarter: { end: a.quarter, filed: a.filed, acc: a.acc }, warn: null, notes: [], sources: [] };
  const use = recs.filter((r) => some(r.p)).sort((x, y) => (x.p.to || x.filed) < (y.p.to || y.filed) ? -1 : 1);
  const last = (k) => { for (let i = use.length - 1; i >= 0; i--) if (use[i].p[k] != null) return { v: use[i].p[k], on: use[i].p.to || use[i].filed, acc: use[i].acc }; return null; };
  const src = (what, x) => { if (x) o.sources.push({ what, on: x.on, acc: x.acc }); };
  o.debt = a.debt; o.yearly = a.yearly; o.yearlyNote = a.yearlyNote; o.guess = !!a.yearlyGuess; o.issue = Math.min(0.4, a.growth / 2); o.lent = a.lent || 0; o.wyfi = 0; o.other = 0; o.btc = 0; o.eth = 0;
  o.shares = a.shares; o.sharesOn = a.sharesOn;
  if (facts && facts.shares && facts.shares[0] > a.sharesOn) { o.shares = facts.shares[1]; o.sharesOn = facts.shares[0]; }
  if (sym === 'MSTR') {
    const h = last('btc'), c = last('cash'); if (h) { o.btc = h.v; o.asOf = h.on; src('Bitcoin held', h); } if (c) { o.cash = c.v; src('Dollar reserve and cash', c); }
    let sh = 0, pf = a.prefBase, n = 0; for (const r of use) { if (r.p.to > a.sharesOn) sh += (r.p.sold || 0) - (r.p.bought || 0); if (r.p.to > a.prefOn) { pf += (r.p.prefSold || 0) - (r.p.prefBought || 0); n++; } }
    if (o.sharesOn === a.sharesOn) { o.shares = a.shares + sh; if (use.length) o.sharesOn = use[use.length - 1].p.to || o.sharesOn; } o.pref = pf; o.weeks = n;
  } else if (sym === 'BMNR') {
    const h = last('eth'), b = last('btc'), c = last('cash'), x = last('other'); if (h) { o.eth = h.v; o.asOf = h.on; src('Ether held', h); } if (b) o.btc = b.v; if (c) { o.cash = c.v; src('Cash and securities', c); } if (x) { o.other = x.v; src('Stakes in other companies', x); }
    o.pref = a.pref;
  } else {
    const h = last('eth'), w = last('wyfi'), c = last('cash'); o.eth = h && h.on >= a.coinsOn ? h.v : a.coins; o.asOf = h && h.on >= a.coinsOn ? h.on : a.coinsOn; src('Ether held', h && h.on >= a.coinsOn ? h : { on: a.coinsOn, acc: '0001213900-26-128444' });
    o.wyfi = w ? w.v : a.wyfi; o.cash = c && c.on >= a.cashOn ? c.v : a.cash; o.pref = a.pref; src('WhiteFiber shares held', w);
    o.lentNote = a.lentNote;
  }
  // a second source for coins: CoinGecko's public treasury list, used only when no filing could be read
  const cg = coinList && coinList[sym]; if (cg && !o.btc && !o.eth) { for (const k of ['btc', 'eth']) if (!o[k] && cg[k.toUpperCase()]) { o[k] = cg[k.toUpperCase()]; o.asOf = cg.on; o.notes.push('Coin count from CoinGecko, because no filing with it could be read.'); } }
  if (a.warn) o.warn = a.warn;
  if (facts && facts.quarter && facts.quarter.end > a.quarter) { o.check = facts.quarter; o.notes.push(`A newer report (${facts.quarter.form} for ${facts.quarter.end}) is out. Its debts have not been re-read yet, so they are still the ones from ${a.quarter}.`); }
  o.sources.push({ what: 'Debt, preferred stock and share count', on: a.quarter, acc: a.acc });
  return o;
}

/* per $1 of today's price, ready for the core's company() */
function perShare(o, px, coin, wyfiAsset, small, prem) {
  const p0 = px, v = (x) => x / o.shares / p0, other = [];
  if (o.wyfi && wyfiAsset) other.push({ n: 'WhiteFiber shares', w: v(o.wyfi * wyfiAsset.px), b: wyfiAsset.b, own: wyfiAsset.own });
  if (o.other) other.push({ n: 'Stakes in other companies', w: v(o.other), b: small.b, own: small.own });
  const coins = [v(o.btc * coin.BTC), v(o.eth * coin.ETH)], cash = v((o.cash || 0) + o.lent), claims = v(o.debt + o.pref), gross = coins[0] + coins[1] + other.reduce((a, x) => a + x.w, 0), nav = gross + cash - claims;
  if (!(nav > 0.02)) return null;
  const m0 = 1 / nav;
  return { s: o.s, kind: 'treasury', coins, other, cash, claims, nav, m0, mT: m0 > 1 ? Math.sqrt(m0) : m0, hm: prem.hm, own: prem.own, perm: prem.perm, bm: 0, issue: o.issue, drag: o.yearly / (nav * o.shares * p0), lev: gross / nav,
    dollars: { coins: o.btc * coin.BTC + o.eth * coin.ETH, other: other.reduce((a, x) => a + x.w, 0) * o.shares * p0, cash: (o.cash || 0) + o.lent, debt: o.debt, pref: o.pref, net: nav * o.shares * p0, cap: o.shares * p0 }, coinPerShare: (o.btc || 0) > (o.eth || 0) ? o.btc / o.shares : o.eth / o.shares, coin: (o.btc * coin.BTC) >= (o.eth * coin.ETH) ? 'BTC' : 'ETH' };
}
module.exports = { CIK, ANCHOR, PARSE, parseMSTR, parseBMNR, parseBTBT, sheet, perShare, flat, some };
