'use strict';
// The Alarms section of the side bar (Khalid, 2026-12-13): Treasury auctions, liquidity, black swan and stress.
// Each block comes from data/alarm-board.json (engine justhodl-alarm-board, daily). A block flashes red once it
// reaches WATCH, faster at ELEVATED, STRESSED and CRISIS, and says in plain words why, against past crises.
// Nothing is worked out here beyond picking what to show; the scoring is the engine's.

const ALARM_DOC = 'data/alarm-board.json';
const ORDER = ['auctions', 'liquidity', 'black_swan', 'stress'];
const BANDS = ['CALM', 'WATCH', 'ELEVATED', 'STRESSED', 'CRISIS'];

const num = (v) => (typeof v === 'number' && isFinite(v) ? v : null);
const str = (v) => (typeof v === 'string' && v.trim() ? v.trim() : '');

// A measure's value as words: 4.21%, 62 bp, $12.3bn, 1.25.
function valueText(m) {
  const v = num(m && m.value);
  if (v == null) return '';
  const places = Number.isInteger(m.places) ? Math.max(0, Math.min(4, m.places)) : 2;
  const u = str(m.unit);
  const t = v.toFixed(places);
  if (!u) return t;
  if (u === '%') return t + '%';
  if (u === '%chg') return (v > 0 ? '+' : '') + t + '%';
  if (u === 'x') return t + 'x';
  if (u === 'pp' || u === 'pt') return (v > 0 ? '+' : '') + t + ' pt';
  if (u.startsWith('$')) return (v < 0 ? '-$' : '$') + Math.abs(v).toFixed(places) + u.slice(1);
  return t + ' ' + u;
}

function levelOf(b) {
  const l = num(b && b.level);
  if (l != null) return Math.max(0, Math.min(4, Math.round(l)));
  const i = BANDS.indexOf(str(b && b.band).toUpperCase());
  return i < 0 ? 0 : i;
}

// The doc -> what the side bar draws. Blocks in a fixed order; each with its band, why lines and its parts,
// the flagged ones first.
function alarmsFrom(doc) {
  if (!doc || !Array.isArray(doc.blocks)) return null;
  const byId = {};
  doc.blocks.forEach(b => { if (b && b.id) byId[b.id] = b; });
  const blocks = [];
  for (const id of ORDER) {
    const b = byId[id];
    if (!b) continue;
    const level = levelOf(b);
    const ms = (Array.isArray(b.measures) ? b.measures : []).filter(m => m && m.name);
    const parts = ms.map(m => ({
      id: str(m.id), name: str(m.name), value: valueText(m), band: str(m.band) || BANDS[levelOf(m)], level: levelOf(m),
      rank: num(m.rank), date: str(m.date), why: str(m.why),
    })).sort((a, b2) => (b2.level - a.level) || ((b2.rank == null ? -1 : b2.rank) - (a.rank == null ? -1 : a.rank)));
    blocks.push({
      id, title: str(b.title) || id, band: BANDS[level], level, flash: level, score: num(b.score),
      flagged: num(b.flagged) || 0, parts: parts.length, like: str(b.like_name),
      why: (Array.isArray(b.why) ? b.why : []).map(str).filter(Boolean),
      top: parts.slice(0, 4), href: str(b.href) || '/alarm-board.html#' + id,
      signsOn: num(b.signs_on), followRate: b.follow_rate || null,
    });
  }
  if (!blocks.length) return null;
  return {
    headline: str(doc.headline), asOf: str(doc.as_of), generated: str(doc.generated_at),
    flashing: blocks.filter(b => b.level > 0).length, blocks,
  };
}

// Blocks whose band rose since the last read (a toast for each); a block that eased is noted, not toasted.
function alarmChanges(prev, alarms) {
  const out = [];
  if (!alarms) return out;
  for (const b of alarms.blocks) {
    const was = prev && prev[b.id];
    if (was == null || was === b.band) continue;
    out.push({ id: b.id, title: b.title, from: was, to: b.band, up: BANDS.indexOf(b.band) > BANDS.indexOf(was), href: b.href, why: b.why[1] || b.why[0] || '' });
  }
  return out;
}
function alarmStates(alarms) {
  const s = {};
  if (alarms) alarms.blocks.forEach(b => { s[b.id] = b.band; });
  return s;
}

module.exports = { ALARM_DOC, ORDER, BANDS, valueText, alarmsFrom, alarmChanges, alarmStates };
