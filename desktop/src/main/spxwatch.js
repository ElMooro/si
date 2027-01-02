'use strict';
// S&P 500 screens inside Watch (Khalid, 2026-12-13): "big stock in sp500 that are dumping for the day, week, month, the
// ones at the bottom, the ones at their tops. With the highest candles size and the lowest candles size, the ones with
// the tightest Bollinger band. And the ones stretch wayy pass their bollinger band. The ones forming double bottom or
// about to form a double bottom. The ones forming a double top or about to form a double top" and "the ones who almost
// are hitting a ceiling and the ones who almost have a floor underneath them".
// Everything comes from data/sp500-watch.json (engine justhodl-sp500-watch, daily). Nothing is worked out here beyond
// picking what to show.

const SPX_DOC = 'data/sp500-watch.json';
const ROWS = 8;
const num = (v) => (typeof v === 'number' && isFinite(v) ? v : null);
const str = (v) => (typeof v === 'string' && v.trim() ? v.trim() : '');
// short tab labels for the side bar
const LABELS = {
  dump_d1: 'Dump 1D', dump_w1: 'Dump 1W', dump_m1: 'Dump 1M', lows: 'Lows', highs: 'Highs', ceiling: 'Ceiling', floor: 'Floor',
  big_candles: 'Big candle', small_candles: 'Small candle', bb_tight: 'Tight bands', bb_stretched: 'Stretched',
  dbl_bottom: 'Dbl bottom', dbl_top: 'Dbl top',
};
const TONE = { dump_d1: 'bad', dump_w1: 'bad', dump_m1: 'bad', lows: 'bad', highs: 'good', ceiling: 'warn', floor: 'good',
  big_candles: 'warn', small_candles: 'none', bb_tight: 'warn', bb_stretched: 'warn', dbl_bottom: 'good', dbl_top: 'bad' };

function rowTone(id, r) {
  if (id === 'bb_stretched') return /^\+/.test(str(r.value)) ? 'good' : 'bad';
  if (id === 'big_candles') return num(r.d1) != null && r.d1 < 0 ? 'bad' : 'good';
  return TONE[id] || 'none';
}

function spxFrom(doc) {
  if (!doc || !Array.isArray(doc.lists) || !doc.lists.length) return null;
  const lists = doc.lists.filter(x => x && str(x.id)).map(x => ({
    id: x.id, label: LABELS[x.id] || str(x.title), title: str(x.title), why: str(x.why), total: num(x.n) || 0,
    rows: (Array.isArray(x.rows) ? x.rows : []).slice(0, ROWS).map(r => ({
      t: str(r.t), name: str(r.n), sec: str(r.sec), value: str(r.value), note: str(r.note), status: str(r.status),
      d1: num(r.d1), w1: num(r.w1), m1: num(r.m1), capB: num(r.cap_b), px: num(r.px), tone: rowTone(x.id, r),
    })).filter(r => r.t),
  }));
  const u = doc.universe || {};
  return { asOf: str(doc.as_of), generatedAt: str(doc.generated_at), screened: num(u.screened), rule: str(u.rule), lists, note: str(doc.note) };
}

module.exports = { spxFrom, SPX_DOC, LABELS };
