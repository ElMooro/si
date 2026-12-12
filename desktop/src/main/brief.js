'use strict';
// "This stock": what the site's engines say about the symbol on the chart in view, in the app's menu.
// It reads the engines' per-ticker documents (smart money footprints, 13F managers, mutual funds) and the
// catalyst calendar's earnings dates. Each row opens the page that shows the full read. A row whose
// engine has no document for the symbol is left out; nothing is filled in.
// The functions above the class are pure (unit tested); SymbolBrief does the fetching.

const DOCS = {
  smart: (t) => `data/smart-money-footprints/t/${t}.json`,
  inst: (t) => `data/institutions/t/${t}.json`,
  funds: (t) => `data/fund-owners/t/${t}.json`,
};
const CACHE_MS = 15 * 60 * 1000;

const num = (v) => (typeof v === 'number' && isFinite(v) ? v : (typeof v === 'string' && v.trim() !== '' && isFinite(+v) ? +v : null));
const str = (v) => (typeof v === 'string' && v.trim() ? v.trim() : '');
const sentence = (s) => (s ? s.charAt(0).toUpperCase() + s.slice(1).toLowerCase() : '');

// Only plain stock and fund tickers have per-ticker engine documents.
function briefSymbol(sym) {
  const s = String(sym || '').trim().toUpperCase().replace(/^(NASDAQ|NYSE|AMEX|ARCA|BATS|NYSEARCA):/, '');
  return /^[A-Z]{1,5}([.\-][A-Z]{1,2})?$/.test(s) ? s.replace('.', '-') : '';
}

function money(v) {
  if (v == null) return '';
  const a = Math.abs(v), sg = v < 0 ? '-' : '';
  if (a >= 1e12) return `${sg}$${(a / 1e12).toFixed(1)}T`;
  if (a >= 1e9) return `${sg}$${(a / 1e9).toFixed(1)}B`;
  if (a >= 1e6) return `${sg}$${(a / 1e6).toFixed(0)}M`;
  if (a >= 1e3) return `${sg}$${(a / 1e3).toFixed(0)}K`;
  return `${sg}$${a.toFixed(0)}`;
}
const count = (v) => (v == null ? '' : Math.round(v).toLocaleString('en-US'));
const signed = (v) => (v == null ? '' : (v > 0 ? '+' : v < 0 ? '−' : '±') + Math.abs(Math.round(v)).toLocaleString('en-US'));
function quarterOf(iso) {
  const m = /^(\d{4})-(\d{2})/.exec(String(iso || ''));
  return m ? `Q${Math.ceil(+m[2] / 3)} ${m[1]}` : '';
}
function flowWords(net) {
  if (net == null) return '';
  return net >= 0 ? `net bought ${money(net)}` : `net sold ${money(-net)}`;
}

function smartRow(d, t) {
  if (!d || typeof d !== 'object') return null;
  const verdict = str(d.verdict), score = num(d.score);
  if (!verdict && score == null) return null;
  const legs = d.legs && typeof d.legs === 'object' ? d.legs : {};
  const name = (k) => (legs[k] && str(legs[k].label)) || k;
  const buying = Array.isArray(d.buying) ? d.buying.map(name) : [];
  const selling = Array.isArray(d.selling) ? d.selling.map(name) : [];
  const v = verdict.toUpperCase();
  const tone = /BUY|ACCUM/.test(v) ? 'good' : /SELL|DISTRIB/.test(v) ? 'bad' : 'warn';
  return {
    id: 'smart', title: 'Smart money', tone,
    value: [sentence(verdict), score != null ? `score ${score > 0 ? '+' : ''}${score.toFixed(0)}` : ''].filter(Boolean).join(', '),
    sub: [buying.length ? `buying: ${buying.join(', ')}` : '', selling.length ? `selling: ${selling.join(', ')}` : ''].filter(Boolean).join(' · '),
    tip: Object.values(legs).map(l => l && str(l.why)).filter(Boolean).join('\n'),
    href: `/smart-money-footprints.html?t=${encodeURIComponent(t)}`, asOf: str(d.as_of || d.generated_at),
  };
}
function tapeRow(d, t) {
  const td = d && d.tape_detail;
  if (!td || typeof td !== 'object') return null;
  const label = str(td.label), score = num(td.score);
  if (!label && score == null) return null;
  const tone = score == null ? '' : score >= 20 ? 'good' : score <= -20 ? 'bad' : 'warn';
  const ad = num(td.acc_days) != null && num(td.dist_days) != null ? `${td.acc_days} accumulation days, ${td.dist_days} distribution days` : '';
  return {
    id: 'tape', title: 'Tape', tone,
    value: [sentence(label), str(td.grade) ? `grade ${td.grade}` : ''].filter(Boolean).join(', '),
    sub: ad, tip: ad ? `${ad} (latest ${str(td.date)})` : '',
    href: `/smart-money-footprints.html?t=${encodeURIComponent(t)}`, asOf: str(td.date),
  };
}
function shortRow(d, t) {
  const s = d && d.short, b = d && d.borrow;
  const pf = s && num(s.pct_float), dtc = s && num(s.days_to_cover), fee = b && num(b.fee);
  if (pf == null && fee == null) return null;
  const tone = pf != null && pf >= 15 ? 'bad' : pf != null && pf >= 7 ? 'warn' : '';
  return {
    id: 'short', title: 'Short interest', tone,
    value: [pf != null ? `${pf.toFixed(1)}% of float` : '', dtc != null ? `${dtc.toFixed(1)} days to cover` : ''].filter(Boolean).join(' · '),
    sub: fee != null ? `borrow fee ${fee.toFixed(2)}%` : '',
    tip: 'Short interest and the cost to borrow the shares', href: `/smart-money-footprints.html?t=${encodeURIComponent(t)}`,
  };
}
function congressRow(d, t) {
  const iso = (v) => { const m = /^(\d{1,2})\/(\d{1,2})\/(\d{4})$/.exec(v); return m ? `${m[3]}-${m[1].padStart(2, '0')}-${m[2].padStart(2, '0')}` : v; };
  const list = (d && Array.isArray(d.congress) ? d.congress.filter(x => x && str(x.date)) : [])
    .map(x => ({ ...x, date: iso(str(x.date)) })).sort((a, b) => (a.date < b.date ? -1 : a.date > b.date ? 1 : 0));
  if (!list.length) return null;
  const buys = list.filter(x => /purchase|buy/i.test(str(x.type))).length, sells = list.filter(x => /sale|sell/i.test(str(x.type))).length;
  const who = [...new Set(list.map(x => str(x.who)).filter(Boolean))];
  return {
    id: 'congress', title: 'Congress trades', tone: '',
    value: [buys ? `${buys} purchase${buys === 1 ? '' : 's'}` : '', sells ? `${sells} sale${sells === 1 ? '' : 's'}` : ''].filter(Boolean).join(', ') || `${list.length} trades`,
    sub: `latest ${str(list[list.length - 1].date)}${who.length ? ' · ' + who.slice(0, 2).join(', ') + (who.length > 2 ? ` and ${who.length - 2} more` : '') : ''}`,
    tip: list.map(x => `${str(x.date)} ${str(x.who)} ${str(x.type)} ${str(x.amount)}`).join('\n'),
    href: `/smart-money-footprints.html?t=${encodeURIComponent(t)}`,
  };
}
function instRow(d, t) {
  const s = d && d.summary;
  if (!s || num(s.holders) == null) return null;
  const chg = num(s.holders_before) != null ? s.holders - s.holders_before : null;
  const net = num(s.net_usd);
  return {
    id: 'inst', title: `13F managers${quarterOf(d.period) ? ', ' + quarterOf(d.period) : ''}`, tone: net == null ? '' : net > 0 ? 'good' : 'bad',
    value: `${count(s.holders)} hold it${chg != null ? ' (' + signed(chg) + ')' : ''}`,
    sub: [flowWords(net), num(s.pct_out) != null ? `${s.pct_out.toFixed(0)}% of shares` : ''].filter(Boolean).join(' · '),
    tip: `New ${count(s.new)}, closed ${count(s.closed)}, added ${count(s.added)}, cut ${count(s.cut)}`,
    href: `/institutional-money.html?t=${encodeURIComponent(t)}`, asOf: str(d.period),
  };
}
function fundsRow(d, t) {
  const s = d && d.summary;
  if (!s || num(s.funds) == null) return null;
  const chg = num(s.funds_b) != null ? s.funds - s.funds_b : null;
  const net = num(s.net);
  const rep = d.period && str(d.period.newest_report);
  return {
    id: 'funds', title: `Mutual funds${rep ? ', ' + quarterOf(rep) : ''}`, tone: net == null ? '' : net > 0 ? 'good' : 'bad',
    value: `${count(s.funds)} funds${chg != null ? ' (' + signed(chg) + ')' : ''}`,
    sub: [flowWords(net), num(s.out) != null ? `${s.out.toFixed(0)}% of shares` : ''].filter(Boolean).join(' · '),
    tip: `New ${count(s.new)}, closed ${count(s.closed)}, added ${count(s.add)}, cut ${count(s.cut)} (funds' N-PORT reports)`,
    href: `/institutional-money.html?t=${encodeURIComponent(t)}`, asOf: rep,
  };
}
// The next earnings date (or one just reported) from the catalyst calendar.
function earningsRow(cal, t, now) {
  const ev = cal && Array.isArray(cal.events) ? cal.events : [];
  const today = new Date(now).toISOString().slice(0, 10);
  const mine = ev.filter(e => e && str(e.ticker).toUpperCase().replace('.', '-') === t && /^EARNINGS/.test(str(e.type)) && /^\d{4}-\d{2}-\d{2}$/.test(str(e.date)));
  const next = mine.filter(e => e.type === 'EARNINGS' && e.date >= today).sort((a, b) => (a.date < b.date ? -1 : 1))[0];
  const when = (e) => {
    const s = str(e.session || e.time).toUpperCase();
    return s === 'BMO' ? 'before the open' : s === 'AMC' ? 'after the close' : '';
  };
  if (next) {
    const est = num(next.consensus);
    return { id: 'earnings', title: 'Earnings', tone: next.date === today ? 'warn' : '', date: next.date, value: '', session: when(next),
      sub: est != null ? `estimate ${est.toFixed(2)} a share` : '', tip: str(next.subtitle) || str(next.title), href: '/catalyst-calendar.html' };
  }
  const past = mine.filter(e => e.date < today || e.type === 'EARNINGS_ACTUAL').sort((a, b) => (a.date < b.date ? 1 : -1))[0];
  if (past) return { id: 'earnings', title: 'Earnings', tone: '', date: past.date, value: '', reported: true, sub: str(past.subtitle), tip: str(past.title), href: '/catalyst-calendar.html' };
  return null;
}

function buildBrief(t, docs, cal, now) {
  const rows = [smartRow(docs.smart, t), tapeRow(docs.smart, t), instRow(docs.inst, t), fundsRow(docs.funds, t), shortRow(docs.smart, t), congressRow(docs.smart, t), earningsRow(cal, t, now)].filter(Boolean);
  const src = docs.smart || docs.inst || docs.funds || {};
  const name = str(src.n || src.name) || (docs.funds && docs.funds.summary && str(docs.funds.summary.n)) || '';
  const sector = str(src.ind || src.industry || src.sec || src.sector);
  return { symbol: t, name, sector, rows };
}

class SymbolBrief {
  constructor({ fetchDoc, calendar, onChange, log, now }) {
    this.fetchDoc = fetchDoc;
    this.calendar = calendar || (() => null);
    this.onChange = onChange || (() => {});
    this.log = log || (() => {});
    this.now = now || (() => Date.now());
    this.cache = new Map();   // t -> { at, docs }
    this.current = null;      // the brief shown
    this.want = '';
  }
  state() { return this.current; }
  async show(sym) {
    const t = briefSymbol(sym);
    this.want = t;
    if (!t) { if (this.current) { this.current = null; this.onChange(null); } return null; }
    let hit = this.cache.get(t);
    if (!hit || this.now() - hit.at > CACHE_MS) {
      const docs = {};
      await Promise.all(Object.keys(DOCS).map(async k => { docs[k] = await this.fetchDoc(DOCS[k](t)); }));
      hit = { at: this.now(), docs };
      this.cache.set(t, hit);
      if (this.cache.size > 60) this.cache.delete(this.cache.keys().next().value);
    }
    if (this.want !== t) return null;   // the user moved on while this was loading
    this.current = buildBrief(t, hit.docs, this.calendar(), this.now());
    this.onChange(this.current);
    return this.current;
  }
  // The calendar arrives on its own clock: rebuild the brief shown when it changes (no new fetch).
  rebuild() {
    const hit = this.want && this.cache.get(this.want);
    if (!hit || !this.current || this.current.symbol !== this.want) return null;
    const next = buildBrief(this.want, hit.docs, this.calendar(), this.now());
    if (JSON.stringify(next) === JSON.stringify(this.current)) return this.current;
    this.current = next;
    this.onChange(next);
    return next;
  }
  refresh() { if (this.want) { this.cache.delete(this.want); return this.show(this.want); } return Promise.resolve(null); }
}

module.exports = { SymbolBrief, briefSymbol, buildBrief, smartRow, tapeRow, instRow, fundsRow, shortRow, congressRow, earningsRow, money, quarterOf, DOCS };
