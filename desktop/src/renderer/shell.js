'use strict';
/* global jh, JHIcon */
// The app's frame: top bar with tabs, the menu on the left (built from the menu index), status bar.
const S = { momTab: (() => { try { return localStorage.getItem('jh-mom-tab') || ''; } catch (e) { return ''; } })(), spxTab: (() => { try { return localStorage.getItem('jh-spx-tab') || ''; } catch (e) { return ''; } })(), index: null, source: '', tabs: { tabs: [], active: null }, prefs: {}, update: { state: 'off' }, version: '', site: '', watch: null, tape: null, wsAsk: false, alerts: null, paAsk: null };
const $ = (s) => document.querySelector(s);
const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const X_ICON = '<svg viewBox="0 0 24 24"><path d="M6 6l12 12M18 6L6 18"/></svg>';
const CHEV = '<svg class="chev" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M6 9l6 6 6-6"/></svg>';

function deskByKey(k) { return S.index && S.index.desks.find(d => d.key === k); }
function itemId(it) { return it.type === 'desk' ? 'desk:' + it.key : it.type === 'page' ? 'page:' + it.href : 'engine:' + it.name; }
function itemFromId(id) {
  const i = id.indexOf(':');
  const type = id.slice(0, i), v = id.slice(i + 1);
  if (type === 'desk') { const d = deskByKey(v); return d && { type: 'desk', key: v, title: d.title, glyph: d.glyph }; }
  if (type === 'page') { const p = S.index && S.index.pages.find(x => x.href === v); const fm = /^\/chart\.html\?fn=([A-Z0-9]+)$/.exec(v); return { type: 'page', href: v, title: (p && p.title) || (fm ? fm[1] + ' <GO> on the chart' : v.replace(/^\//, '').replace(/\.html$/, '')) }; }
  if (type === 'engine') return { type: 'engine', name: v, title: v };
  return null;
}
function itemLabel(it) {
  if (it.type === 'desk') { if (it.title) return it.title; const d = deskByKey(it.key); return d ? d.title : it.key; }
  if (it.type === 'page') return it.title || it.href;
  return it.title || it.name;
}
function itemTip(it) {
  if (it.type === 'desk') { const d = deskByKey(it.key); return d ? `${d.title}${d.subtitle ? ' · ' + d.subtitle : ''}\nOpens inside the chart. Ctrl+click opens it in its own tab.` : ''; }
  if (it.type === 'page') return `${it.title || ''}\n${it.href}\nCtrl+click opens a new tab.`;
  return it.name;
}

function favColor(id) { return JHFavs.colorOf(S.prefs.favColors, id); }
function isFav(id) { return (S.prefs.favorites || []).includes(id); }

function itemHtml(it, opts = {}) {
  const id = itemId(it);
  const fav = isFav(id), col = fav ? favColor(id) : '';
  const d = it.type === 'desk' ? deskByKey(it.key) : null;
  const glyph = d && d.glyph ? esc(d.glyph) : (it.type === 'page' ? '•' : it.type === 'engine' ? '◦' : '');
  const style = col ? ` style="--tag:${JHFavs.hexOf(col)}"` : '';
  const favTip = fav ? `Favourite${col ? ' · ' + col : ''}. Click to change its colour or remove it` : 'Add to favourites';
  const moves = opts.inFav ? `<button class="a-up" title="Move up">${JHIcon('up')}</button><button class="a-down" title="Move down">${JHIcon('down')}</button>` : '';
  return `<div class="it${col ? ' tagged' : ''}" role="button" tabindex="0" data-id="${esc(id)}"${opts.inFav ? ` draggable="true" data-fav="${esc(col || 'none')}"` : ''}${style} title="${esc(itemTip(it))}">` +
    `<span class="gl">${glyph}</span><span class="lb">${esc(itemLabel(it))}</span>` +
    `<span class="acts">${moves}<button class="a-tab" title="Open in a new tab">${JHIcon('newtab')}</button>` +
    `<button class="a-fav ${fav ? 'fav-on' : ''}" title="${esc(favTip)}">${JHIcon('star')}</button></span></div>`;
}

function sectionHtml(id, title, icon, items, opts = {}) {
  if (!items.length && !opts.keepEmpty) return '';
  const closed = !opts.open && (S.prefs.collapsedSections || []).includes(id);
  return `<div class="sec ${closed ? 'closed' : ''}" data-sec="${esc(id)}">` +
    `<button class="sec-h" title="${esc(title)}">${JHIcon(icon)}<span>${esc(title)}</span><span class="n">${opts.count != null ? opts.count : items.length}</span>${CHEV}</button>` +
    `<div class="sec-b">${opts.top || ''}${items.map(x => itemHtml(x, opts)).join('')}${opts.bottom || ''}</div></div>`;
}

// Favourites: grouped by colour (red on top), a row of colour buttons to show one colour, his order inside each colour.
function favSectionHtml() {
  const ids = S.prefs.favorites || [];
  if (!ids.length) return '';
  const cols = S.prefs.favColors || {}, n = JHFavs.counts(ids, cols);
  let filter = S.prefs.favFilter || '';
  if (filter && !n[filter]) filter = '';
  const chip = (k, label, hex, count) => `<button class="fchip${filter === k ? ' on' : ''}" data-ffilter="${k}" title="${esc(label)} (${count})"${hex ? ` style="--tag:${hex}"` : ''}>` +
    (hex ? '<i></i>' : `<span>${esc(label)}</span>`) + `<b>${count}</b></button>`;
  const chips = `<div class="fchips">${chip('', 'All', '', n.all)}` +
    JHFavs.COLORS.map(c => chip(c.key, c.name + (c.hint ? ' · ' + c.hint : ''), c.hex, n[c.key])).join('') +
    (n.none ? chip('none', 'No colour', '', n.none).replace('<span>No colour</span>', '<span>☆</span>') : '') + '</div>';
  const items = JHFavs.visible(ids, cols, filter).map(itemFromId).filter(Boolean);
  const empty = items.length ? '' : '<div class="fempty">No favourites in this colour yet.</div>';
  return sectionHtml('_fav', 'Favourites', 'star', items, { keepEmpty: true, inFav: true, count: n.all, top: chips, bottom: empty });
}

// The colour picker opens in place under a menu item.
function closePicker() { const p = document.getElementById('fav-picker'); if (p) p.remove(); }
function openPicker(row) {
  closePicker();
  const id = row.dataset.id, fav = isFav(id), cur = fav ? favColor(id) : '';
  const p = document.createElement('div');
  p.id = 'fav-picker';
  p.dataset.for = id;
  p.innerHTML = `<div class="fp-t">${fav ? 'Colour tag' : 'Add to favourites with a colour'}</div><div class="fp-row">` +
    JHFavs.COLORS.map(c => `<button class="fp-c${cur === c.key ? ' on' : ''}" data-fcolor="${c.key}" style="--tag:${c.hex}" title="${esc(c.name + (c.hint ? ' · ' + c.hint : ''))}"></button>`).join('') +
    `<button class="fp-none${fav && !cur ? ' on' : ''}" data-fcolor="" title="${fav ? 'No colour' : 'Add without a colour'}">☆</button></div>` +
    (fav ? '<button class="fp-rm" data-fremove="1">Remove from favourites</button>' : '');
  row.after(p);
  const r = p.getBoundingClientRect(), box = $('#side-scroll').getBoundingClientRect();
  if (r.bottom > box.bottom) $('#side-scroll').scrollTop += r.bottom - box.bottom + 8;
}

// ---------- Watch: live readings from the engines, what changed, coming up, workspaces ----------
function clock(ms, withDay = true) {
  const d = new Date(ms);
  return d.toLocaleString([], withDay ? { weekday: 'short', hour: 'numeric', minute: '2-digit' } : { hour: 'numeric', minute: '2-digit' });
}
function dayOnly(iso) {
  const d = new Date(iso + 'T12:00:00');
  return d.toLocaleDateString([], { weekday: 'short', month: 'short', day: 'numeric' });
}
// Top of Watch: S&P 500 trend, returns and early turn signs; US 10-year and the dollar; fear and greed.
const SPAN_KEYS = [['d', 'Day'], ['w', 'Week'], ['m', 'Month'], ['q', 'Qtr'], ['y', 'Year']];
function chgGrid(chg, bp) {
  return `<div class="mkg">${SPAN_KEYS.map(([k, label]) => {
    const v = chg ? chg[k] : null;
    const txt = v == null ? '–' : bp ? `${v > 0 ? '+' : v < 0 ? '−' : '±'}${Math.abs(v)} bp` : `${v > 0 ? '+' : v < 0 ? '−' : '±'}${Math.abs(v).toFixed(Math.abs(v) >= 10 ? 1 : 2)}%`;
    return `<span class="mkc"><em>${label}</em><b class="${v == null ? '' : v > 0 ? 'up' : v < 0 ? 'dn' : ''}">${esc(txt)}</b></span>`;
  }).join('')}</div>`;
}
function mkRow(name, x, valueText, bp, sub, words) {
  if (!x) return '';
  // For a yield or the dollar, "Bullish" reads oddly: say Rising or Falling.
  const tr = x.trend && words ? { ...x.trend, label: words[x.trend.label] || x.trend.label } : x.trend;
  const tip = [`${name}: ${valueText} (close ${x.asOf})`, tr ? `${tr.label} trend: ${tr.why}.` : '', bp ? 'Changes in basis points of yield.' : '', 'Click to open its chart.'].filter(Boolean).join('\n');
  return `<button class="mkh" data-chart="${esc(x.chart)}" title="${esc(tip)}"><b>${esc(name)}</b><span class="mkv">${esc(valueText)}</span>${tr ? `<span class="mkt tone-${esc(tr.tone)}">${esc(tr.label)}</span>` : ''}</button>` +
    chgGrid(x.chg, bp) + (sub || '');
}
function fgGaugeHtml(fg) {
  if (!fg) return '';
  const v = Math.max(0, Math.min(100, fg.value));
  const arc = (a0, a1, cls) => {
    const p = (a) => { const r = Math.PI * (1 - a / 100); return [60 + 48 * Math.cos(r), 56 - 48 * Math.sin(r)]; };
    const [x0, y0] = p(a0), [x1, y1] = p(a1);
    return `<path class="${cls}" d="M${x0.toFixed(1)} ${y0.toFixed(1)} A48 48 0 0 1 ${x1.toFixed(1)} ${y1.toFixed(1)}"/>`;
  };
  const ang = Math.PI * (1 - v / 100), nx = 60 + 40 * Math.cos(ang), ny = 56 - 40 * Math.sin(ang);
  const tone = v < 45 ? 'bad' : v <= 55 ? 'warn' : 'good';
  const svg = `<svg class="fgsvg" viewBox="0 0 120 64" aria-hidden="true">${arc(0, 24.5, 'b1')}${arc(25.5, 44.5, 'b2')}${arc(45.5, 54.5, 'b3')}${arc(55.5, 74.5, 'b4')}${arc(75.5, 100, 'b5')}` +
    `<line x1="60" y1="56" x2="${nx.toFixed(1)}" y2="${ny.toFixed(1)}" class="ndl"/><circle cx="60" cy="56" r="3.5" class="ndc"/></svg>`;
  const parts = (fg.parts || []).map(p => `<div class="fgp" title="${esc(p.label + (p.score == null ? ': not enough data' : ': ' + p.score + ' of 100 against its last year'))}"><span>${esc(p.short || p.label)}</span><i><b class="${p.score == null ? '' : p.score < 45 ? 'neg' : p.score <= 55 ? 'mid' : 'pos'}" style="width:${p.score == null ? 0 : p.score}%"></b></i></div>`).join('');
  const was = [fg.weekAgo != null ? `week ago ${fg.weekAgo}` : '', fg.monthAgo != null ? `month ago ${fg.monthAgo}` : ''].filter(Boolean).join('<br>');
  const tip = 'Fear and greed, worked out in the app from five market inputs. Each input is ranked against its own last year (0 lowest, 100 highest) and the five are averaged. 0 to 25 extreme fear, 25 to 45 fear, 45 to 55 neutral, 55 to 75 greed, 75 to 100 extreme greed. Closes to ' + fg.date + '.';
  return `<div class="fg" title="${esc(tip)}"><div class="fgtop">${svg}<div class="fgv"><b class="tone-${tone}">${v}</b><span>${esc(fg.label)}</span><em>${was}</em></div></div>${parts}</div>`;
}
const UPDOWN = { Bullish: 'Rising', Bearish: 'Falling' };
// Fed balance sheet (Khalid, 2026-12-13): level, change from a year ago in % and $ billions, speeding up or slowing.
function fedBalanceHtml(f) {
  if (!f) return '';
  const sgn = (v, d = 0) => (v > 0 ? '+' : v < 0 ? '−' : '') + Math.abs(v).toFixed(d);
  const tone = /faster|turned to shrinking/.test(f.pace) && f.pace13 < 0 ? 'bad' : /growing faster|turned to growing/.test(f.pace) ? 'good' : 'none';
  const tip = [`Fed balance sheet $${(f.last / 1000).toFixed(2)} trillion (week of ${f.asOf}).`, `From a year ago: ${sgn(f.yoyB)} billion dollars (${sgn(f.yoyPct, 1)}%).`,
    `Last 13 weeks at an annual pace ${sgn(f.pace13, 1)}%, the 13 weeks before ${sgn(f.pacePrev13, 1)}%: ${f.pace}.`, 'A shrinking balance sheet drains cash from banks and markets; a growing one adds it.', 'Click to open its chart.'].join('\n');
  return `<button class="mkh" data-chart="${esc(f.chart)}" title="${esc(tip)}"><b>Fed balance sheet</b><span class="mkv">$${(f.last / 1000).toFixed(2)}T</span><span class="mkt tone-${tone}">${esc(f.pace)}</span></button>` +
    `<div class="mks">Year: ${esc(sgn(f.yoyB))} B (${esc(sgn(f.yoyPct, 1))}%) · 13 weeks ${esc(sgn(f.pace13, 1))}% a year, before ${esc(sgn(f.pacePrev13, 1))}%</div>`;
}
// Banks' borrowing from the Fed (Khalid, 2026-12-14): flashes on an exponential rise, set against 2008, 2020 and 2023.
function fedLendingHtml(f) {
  if (!f) return '';
  const tip = [`Banks' borrowing from the Fed: every loan on the Fed's books (discount window, the 2023 bank term funding program, the 2008 programs), week of ${f.asOf}.`,
    f.why + '.', f.episodes && f.episodes.length ? 'Past peaks: ' + f.episodes.map(e => `${e.name} $${e.bn.toFixed(1)}B (${e.day})`).join('; ') + '.' : '',
    'It flashes when the 13-week rise is both fast and big: WATCH 1.5x and $5B, ELEVATED 2x and $10B, STRESSED 4x and $25B, CRISIS 8x and $50B.',
    'The September 2019 squeeze did not show here; it was in repo and SOFR.', 'Click to open its chart.'].filter(Boolean).join('\n');
  const tag = f.flash ? f.band : (f.mult >= 1.05 ? 'rising' : f.mult <= 0.95 ? 'falling' : 'steady');
  return `<button class="mkh${f.flash ? ' wflash wf' + f.flash + ' mkfl' : ''}" data-chart="${esc(f.chart)}" title="${esc(tip)}"><b>Banks' Fed borrowing</b><span class="mkv">$${f.last.toFixed(1)}B</span><span class="mkt tone-${f.flash ? 'bad' : 'none'}">${esc(tag)}</span></button>` +
    `<div class="mks tone-${f.flash ? 'bad' : 'none'}">${esc(f.why)}</div>`;
}
// SOFR overnight (Khalid, 2026-12-13): flashes on a spike beyond any Fed move, set against past squeezes.
function sofrHtml(r) {
  if (!r) return '';
  const tip = [r.why, r.range && r.range[1] != null ? `Fed target range ${r.range[0] != null ? r.range[0].toFixed(2) : '?'}% to ${r.range[1].toFixed(2)}%.` : '',
    r.episodes && r.episodes.length ? 'Largest past spikes: ' + r.episodes.map(e => `${e.day} +${e.jump} bp (${e.name})`).join('; ') + '.' : '',
    "It flashes on a jump of 15 bp or more in a day that the Fed did not make, or 5 bp or more above the top of the Fed's range.", 'Click to open its chart.'].filter(Boolean).join('\n');
  const tag = r.flash ? 'Spike' : (r.dayBp ? (r.dayBp > 0 ? '+' : '−') + Math.abs(r.dayBp) + ' bp' : 'steady');
  return `<button class="mkh${r.flash ? ' wflash wf' + r.flash + ' mkfl' : ''}" data-chart="${esc(r.chart)}" title="${esc(tip)}"><b>SOFR overnight</b><span class="mkv">${r.last.toFixed(2)}%</span><span class="mkt tone-${r.flash ? 'bad' : 'none'}">${esc(tag)}</span></button>` +
    chgGrid(r.chg, true) + `<div class="mks tone-${r.flash ? 'bad' : 'none'}">${esc(r.why)}</div>`;
}
// S&P 500 earnings yield, set against the Treasury yields in Watch. It flashes red once any of them is at or above it.
function spxYieldHtml(y) {
  if (!y) return '';
  const pt = (bp) => (Math.abs(bp) / 100).toFixed(2) + ' pt';
  let line;
  if (y.flash) line = y.matched.map(m => `${m.name} ${m.last.toFixed(2)}% is ${m.over ? pt(m.over) + ' above' : 'level with'} it`).join('; ') + '. Treasuries now pay as much as stocks earn.';
  else if (y.closest) line = `${pt(y.gap)} above the ${y.closest.name} (${y.closest.last.toFixed(2)}%), the closest Treasury yield.`;
  else line = '';
  const tip = [`S&P 500 earnings yield ${y.last.toFixed(2)}%: its earnings over its price, 100 divided by a P/E of ${y.pe.toFixed(1)}` + (y.asOf ? ` (${y.asOf})` : '') + '.',
    'It flashes when any Treasury yield in Watch (1-month, 4-week bill, 2-year, 10-year, 30-year) reaches it, because then a Treasury pays as much as the stock market earns.',
    'Its dividend yield, near 1%, sits under every Treasury yield, so the earnings yield is the one to set against them.', 'Click to open the S&P 500 chart.'].join('\n');
  return `<button class="mkh${y.flash ? ' wflash wf3 mkfl' : ''}" data-chart="${esc(y.chart)}" title="${esc(tip)}"><b>S&amp;P 500 yield</b><span class="mkv">${y.last.toFixed(2)}%</span><span class="mkt tone-${y.flash ? 'bad' : 'none'}">${y.flash ? 'Treasury at it' : 'earnings'}</span></button>` +
    (line ? `<div class="mks tone-${y.flash ? 'bad' : 'none'}">${esc(line)}</div>` : '');
}
function marketsHtml() {
  const M = S.markets;
  if (!M || (!M.spx && !M.us10y && !M.dxy)) return '';
  let h = '<div class="mk">';
  if (M.spx) {
    const x = M.spx;
    const cr = x.cross && x.cross.date ? `<div class="mks tone-${x.cross.kind === 'golden' ? 'good' : 'bad'}">${x.cross.kind === 'golden' ? 'Golden' : 'Death'} cross ${esc(x.cross.date)} (${x.cross.barsAgo} trading days ago)</div>` : '';
    const signs = (x.signs || []).slice(0, 5).map(g => `<div class="mks tone-${esc(g.tone || 'none')}">${esc(g.text)}</div>`).join('');
    const sub = (signs || cr) ? `<div class="mksh">Early turn signs</div>${signs}${cr}` : '';
    h += mkRow('S&P 500', x, x.last.toLocaleString([], { maximumFractionDigits: 1, minimumFractionDigits: 1 }), false, sub);
  }
  const R = M.rates || {};
  ['us1m', 'us4w', 'us2y'].forEach(k => { if (R[k]) h += mkRow(R[k].name, R[k], R[k].last.toFixed(2) + '%', true, '', UPDOWN); });
  h += spxYieldHtml(M.spxYield);
  if (M.us10y) h += mkRow('US 10-year', M.us10y, M.us10y.last.toFixed(2) + '%', true, '', UPDOWN);
  if (R.us30y) h += mkRow(R.us30y.name, R.us30y, R.us30y.last.toFixed(2) + '%', true, '', UPDOWN);
  if (R.hy) h += mkRow(R.hy.name, R.hy, R.hy.last.toFixed(2) + '%', true, '', UPDOWN);
  h += fedBalanceHtml(M.fedBalance);
  h += fedLendingHtml(M.fedLending);
  h += sofrHtml(M.sofr);
  if (M.dxy) h += mkRow('Dollar index', M.dxy, M.dxy.last.toFixed(2), false, '', UPDOWN);
  h += fgGaugeHtml(M.fg);
  return h + '</div>';
}
// Global stock market breadth: one stacked bar per group, dumping on the left and booming on the right, all markets last.
const WB_STATES = ['DUMPING', 'FALLING', 'MIXED', 'RISING', 'BOOMING'];
const WB_WORD = { DUMPING: 'dumping', FALLING: 'falling', MIXED: 'mixed', RISING: 'rising', BOOMING: 'booming' };
function worldBreadthHtml(r) {
  const sig = (v) => (v == null ? '–' : (v > 0 ? '+' : v < 0 ? '−' : '') + Math.abs(v).toFixed(0));
  const rows = r.bars.map(b => {
    const n = WB_STATES.reduce((a, k) => a + (b.counts[k] || 0), 0);
    const segs = n ? WB_STATES.filter(k => b.counts[k]).map(k => `<i class="s-${k.toLowerCase()}" style="width:${(100 * b.counts[k] / n).toFixed(2)}%"></i>`).join('') : '';
    const tip = n ? `${b.name}: ${WB_STATES.slice().reverse().map(k => `${b.counts[k] || 0} ${WB_WORD[k]}`).join(', ')}${b.label ? ` · ${b.label}, net ${sig(b.net)}` : ''}` : `${b.name}: no reading`;
    return `<div class="wbr${b.id === 'world' ? ' all' : ''}" title="${esc(tip)}"><span class="wbn">${esc(b.name)}</span><span class="wbs">${segs || '<em>no reading</em>'}</span><span class="wbv tone-${esc(b.tone || 'none')}">${esc(sig(b.net))}</span></div>`;
  }).join('');
  return `<button class="wb" data-href="/world-indices.html" title="World indices breadth: how many markets in each group are booming or dumping, in their own currencies. Click for the monitor."><div class="wsub">Global breadth</div>${rows}` +
    `<div class="wbk"><span><i class="s-booming"></i>booming</span><span><i class="s-rising"></i>rising</span><span><i class="s-mixed"></i>mixed</span><span><i class="s-falling"></i>falling</span><span><i class="s-dumping"></i>dumping</span></div></button>`;
}
// Return outlook: the S&P 500 over the next 1 month, 6 months and 1 year, each against its usual result.
function outlookHtml(r) {
  const sig = (v, d = 1) => (v == null ? '–' : (v > 0 ? '+' : v < 0 ? '−' : '') + Math.abs(v).toFixed(d) + '%');
  const cells = r.cols.map(c => {
    const lo = Math.min(c.low == null ? 0 : c.low, 0), hi = Math.max(c.high == null ? 0 : c.high, 0), span = (hi - lo) || 1;
    const X = (v) => (100 * (v - lo) / span).toFixed(1);
    const bar = c.low != null && c.high != null ? `<span class="rob"><i class="rb" style="left:${X(c.low)}%;width:${(X(c.high) - X(c.low)).toFixed(1)}%"></i>` +
      `<i class="rz" style="left:${X(0)}%"></i>${c.usual == null ? '' : `<i class="ru" style="left:${X(c.usual)}%"></i>`}<i class="re" style="left:${X(c.expected)}%"></i></span>` : '';
    return `<span class="roc tone-${esc(c.tone || 'none')}" title="${esc(`${c.name}: expected ${sig(c.expected)}, usual ${sig(c.usual)}; ${c.up == null ? '?' : c.up.toFixed(0)}% chance of a gain (usual ${c.usualUp == null ? '?' : c.usualUp.toFixed(0)}%); 8 in 10 past outcomes ${sig(c.low, 0)} to ${sig(c.high, 0)}; ${c.verdict}; record ${c.record}`)}">` +
      `<span class="ron">${esc(c.name)}</span><span class="rov">${esc(sig(c.expected))}</span><span class="rou">usual ${esc(sig(c.usual))} · ${c.up == null ? '–' : c.up.toFixed(0)}% up</span>${bar}</span>`;
  }).join('');
  return `<button class="ro" data-href="/return-outlook.html" title="Return outlook: S&P 500 change expected from history, against its usual result. Click for the readings behind it and every call since 1975."><div class="wsub">S&amp;P 500 return outlook</div><div class="rocs">${cells}</div></button>`;
}
// Crisis score areas: every area at WATCH or above flashes red, faster at ELEVATED, STRESSED and CRISIS (Khalid, 2026-12-13).
function crisisAreasHtml(r) {
  const rows = r.areas.map(a => `<div class="cra${a.flash ? ' wflash wf' + a.flash : ''}" title="${esc(`${a.name}: ${a.label}, ${Math.round(a.pct)} of 100 against its own last ten years (${a.band})${a.counts ? ', one of the three in today\'s score' : ''}`)}">` +
    `<span class="cran">${esc(a.name)}</span><span class="crap">${esc(String(Math.round(a.pct)))}</span><span class="crab">${esc(a.band)}</span></div>`).join('');
  return `<button class="cr" data-href="/crisis-score.html" title="The six areas behind the crisis score, most stressed first. Click for the crisis score page."><div class="wsub">Stress areas</div>${rows}</button>`;
}
// Alarms (Khalid, 2026-12-13): Treasury auctions, liquidity, black swan and stress. A block flashes red from WATCH up,
// faster at ELEVATED, STRESSED and CRISIS, and says why against past crises. Its parts follow, the flagged ones first.
function alarmsSectionHtml() {
  const al = S.watch && S.watch.alarms;
  if (!al || !al.blocks || !al.blocks.length) return '';
  const blocks = al.blocks.map(b => {
    const why = b.why.slice(0, 2).map(t => `<div class="alw">${esc(t)}</div>`).join('');
    const parts = b.top.map(p => `<div class="alp${p.level ? ' hot' : ''}" title="${esc(p.why || p.name)}"><span class="aln">${esc(p.name)}</span><span class="alv">${esc(p.value)}</span><span class="alb2">${esc(p.band)}</span></div>`).join('');
    const more = b.parts > b.top.length ? `<div class="alm">${b.parts - b.top.length} more parts on the page</div>` : '';
    const tip = [b.title + ': ' + b.band + (b.score != null ? ', block score ' + Math.round(b.score) + ' of 100' : ''), ...b.why, 'Click for every part, its history since 1996 and how it read in past crises.'].join('\n');
    return `<button class="al lv${b.level}${b.level ? ' wflash wf' + b.level : ''}" data-href="${esc(b.href)}" data-alarm="${esc(b.id)}" title="${esc(tip)}">` +
      `<div class="alh"><b>${esc(b.title)}</b><span class="alband">${esc(b.band)}</span></div>${why}${parts}${more}</button>`;
  }).join('');
  const head = al.headline ? `<div class="wsub quiet">${esc(al.headline)}${al.asOf ? ` (${esc(al.asOf)})` : ''}</div>` : '';
  return sectionHtml('_alarms', 'Alarms', 'bell', [], { keepEmpty: true, count: al.flashing, top: head + blocks });
}
// Leverage (Khalid, 2026-12-13): margin debt from FINRA, then money into or out of 3x bull and 3x inverse funds over a
// day, a week, a month and three months, and how each side performed. Margin debt flashes when its year change ranks
// in the top 15% since 1997.
function levSparkSvg(vals) {
  if (!vals || vals.length < 3) return '';
  const lo = Math.min(...vals), hi = Math.max(...vals), sp = (hi - lo) || 1, w = 120, h = 22;
  const pts = vals.map((v, i) => `${(i * w / (vals.length - 1)).toFixed(1)},${(h - 2 - (v - lo) * (h - 4) / sp).toFixed(1)}`).join(' ');
  return `<svg class="lvsp" viewBox="0 0 ${w} ${h}" preserveAspectRatio="none"><polyline points="${pts}"/></svg>`;
}
function leverageSectionHtml() {
  const lv = S.watch && S.watch.leverage;
  if (!lv) return '';
  const tone = (v) => (v == null ? '' : v > 0 ? ' up' : v < 0 ? ' dn' : '');
  let html = '';
  const m = lv.margin;
  if (m) {
    const tip = [...m.why, m.record ? `Record $${m.record.debt_b} billion (${m.record.month}).` : '', 'Click for the leverage page.'].filter(Boolean).join('\n');
    html += `<button class="lvm${m.level ? ' wflash wf' + m.level : ''}" data-href="${esc(m.href)}" data-lev="margin" title="${esc(tip)}">` +
      `<div class="alh"><b>Margin debt</b><span class="lvv">$${m.debtB == null ? '–' : m.debtB.toFixed(0)}B</span></div>` +
      `<div class="lvr"><span class="${tone(m.yoyPct).trim()}">${esc(m.yoyPct == null ? '–' : (m.yoyPct > 0 ? '+' : '') + m.yoyPct.toFixed(1) + '% year')}</span>` +
      `<span>${esc(m.yoyB == null ? '' : (m.yoyB > 0 ? '+$' : '−$') + Math.abs(m.yoyB).toFixed(0) + 'B')}</span><span>${esc(m.month)}</span></div>` +
      `${levSparkSvg(m.spark)}<div class="alw">${esc(m.pace ? 'Borrowing ' + m.pace + '. ' : '')}${esc(m.rank == null ? '' : 'Year change higher than ' + Math.round(m.rank) + '% of years since ' + m.since.slice(0, 4) + '.')}</div></button>`;
  }
  const sideHtml = (sd) => {
    const flows = sd.flows.map(f => `<span class="lvc${tone(f.m)}"><i>${esc(f.label)}</i>${esc(f.text)}</span>`).join('');
    const perf = sd.perf.filter(p => ['d1', 'w1', 'm1', 'ytd', 'y1'].includes(p.k)).map(p => `<span class="lvc${tone(p.v)}"><i>${esc(p.label)}</i>${esc(p.text)}</span>`).join('');
    const top = sd.top.slice(0, 3).map(x => `<div class="alp" title="${esc(x.name)}"><span class="aln">${esc(x.t)} <em>${esc(x.aumB == null ? '' : '$' + x.aumB.toFixed(1) + 'B')}</em></span><span class="alv">${esc(x.m1Text)} 1M</span><span class="alb2 lvret${tone(x.ret)}">${esc(x.retText)}</span></div>`).join('');
    return `<button class="lvs ${sd.key}" data-href="${esc(lv.href)}" data-lev="${sd.key}" title="${esc(sd.name + ': ' + sd.n + ' funds holding $' + (sd.aumB == null ? '?' : sd.aumB.toFixed(1)) + ' billion. Money in or out from creations and redemptions; returns weighted by assets. Click for the leverage panel.')}">` +
      `<div class="alh"><b>${esc(sd.name)}</b><span class="lvv">$${sd.aumB == null ? '–' : sd.aumB.toFixed(1)}B</span></div>` +
      `<div class="lvl">Money in or out</div><div class="lvg">${flows}</div><div class="lvl">Performance</div><div class="lvg">${perf}</div>${top}</button>`;
  };
  html += sideHtml(lv.bull) + sideHtml(lv.bear);
  const lean = lv.lean ? `<div class="wsub quiet">3x money ${esc(lv.lean)}: bull less inverse ${esc(lv.netText)} in a month${lv.asOf ? ` (${esc(lv.asOf)})` : ''}</div>` : '';
  return sectionHtml('_leverage', 'Leverage', 'action', [], { keepEmpty: true, count: m && m.level ? '!' : '', top: lean + html });
}
// S&P 500 screens inside Watch (Khalid, 2026-12-13): the largest members dumping over a day, a week and a month, at
// their lows and highs, near a ceiling, with a floor, biggest and smallest candles, tightest and stretched Bollinger
// bands, double bottoms and tops. A tab picks the screen; a row opens the stock's chart.
// Momentum inside Watch (Khalid, 2026-12-14: "Add momentum to watch"): the S&P 500's own momentum first, then a tab
// for sectors ranked by momentum and tabs for the stocks with the most and least momentum, leaders first.
function momentumHtml() {
  const M = S.watch && S.watch.momentum;
  if (!M) return '';
  const sg = (v) => (v == null ? '' : (v > 0 ? '+' : v < 0 ? '−' : '') + Math.abs(v).toFixed(1) + '%');
  const sp = M.spx;
  const spRow = sp ? `<button class="wr tone-${esc(sp.tone)}" data-chart="SPY" title="${esc(`S&P 500 momentum is ${sp.word}: 1 month ${sg(sp.m)}, 3 months ${sg(sp.q)}, 6 months ${sg(sp.h)}, 12 months ${sg(sp.y)}${M.spxAsOf ? ' (to ' + M.spxAsOf + ')' : ''}.\nClick to open its chart.`)}"><i></i><span class="wt">S&P 500 momentum</span><span class="wv">${esc(sp.word)} · ${esc(sp.text)}</span></button>` : '';
  const tabsList = [{ id: 'sectors', label: 'Sectors', title: 'Sectors ranked by momentum', total: M.sectors.length }, ...M.lists];
  let pick = tabsList.find(l => l.id === S.momTab) || tabsList.find(l => l.id === 'most') || tabsList[0];
  const tabs = `<div class="sbtabs sxtabs">${tabsList.map(l => `<button class="sbt sxt${l === pick ? ' on' : ''}" data-mmtab="${esc(l.id)}" title="${esc(l.title + ' (' + l.total + ')')}">${esc(l.label)}<b>${l.total}</b></button>`).join('')}</div>`;
  let body = '';
  if (pick.id === 'sectors') {
    const n = M.sectors.length;
    body = M.sectors.map((x, i) => {
      const tone = i < 3 ? 'good' : i >= n - 3 ? 'bad' : 'none';
      const tip = `${x.name}: average momentum score ${x.score} of 100 across ${x.n} S&P 500 stocks.\nStrongest: ${x.top.join(', ')}\nWeakest: ${x.bottom.join(', ')}`;
      return `<button class="sb sxw mmw tone-${tone}" data-chart="${esc(x.top[0] || 'SPY')}" title="${esc(tip + '\nClick to open the strongest one on the chart.')}"><i></i><span class="st">${esc(String(i + 1))}</span><span class="sn">${esc(x.name)}</span><span class="sv">${esc(String(x.score))}</span><span class="ss">${esc(x.top.slice(0, 2).join(', '))}</span></button>`;
    }).join('');
  } else {
    body = pick.rows.map(r => {
      const tip = [r.t + (r.name ? ' · ' + r.name : '') + (r.sec ? ' · ' + r.sec : '') + (r.leader ? ' · industry leader' : ''),
        `Momentum score ${r.score == null ? '?' : r.score} of 100`,
        [r.m1 != null ? '1 month ' + sg(r.m1) : '', r.m3 != null ? '3 months ' + sg(r.m3) : '', r.m6 != null ? '6 months ' + sg(r.m6) : '', r.y1 != null ? '12 months ' + sg(r.y1) : ''].filter(Boolean).join(', '),
        r.offHigh != null ? `${Math.abs(r.offHigh).toFixed(1)}% under its 52-week high` : '', 'Click to open its chart.'].filter(Boolean).join('\n');
      return `<button class="sb sxw mmw tone-${esc(r.tone)}" data-chart="${esc(r.t)}" title="${esc(tip)}"><i></i><span class="st">${esc(r.t)}${r.leader ? '<em class="ldr" title="Industry leader">L</em>' : ''}</span>` +
        `<span class="sn">${esc(r.name)}</span><span class="sv">${esc(sg(r.m3))}</span><span class="ss">${esc(r.score == null ? '' : 'score ' + r.score)}</span></button>`;
    }).join('');
    if (pick.total > pick.rows.length) body += `<div class="wsub quiet">${pick.total - pick.rows.length} more on the momentum page.</div>`;
  }
  const head = `<div class="wsub" title="${esc('Momentum score: the momentum engine ranks the S&P 500 on 1, 3, 6 and 12 month returns, 12-1 month momentum, risk-adjusted momentum and nearness to the 52-week high.' + (M.screened ? ' ' + M.screened + ' stocks scored.' : ''))}">Momentum${M.asOf ? `<em class="sxd">${esc(M.asOf)}</em>` : ''}</div>`;
  return head + spRow + tabs + body + `<button class="sbmore" data-href="/momentum.html" title="Every momentum ranking">Open the momentum page</button>`;
}
function spxScreensHtml() {
  const X = S.watch && S.watch.spx;
  if (!X || !X.lists || !X.lists.length) return '';
  let pick = X.lists.find(l => l.id === S.spxTab);
  if (!pick) pick = X.lists[0];
  const tabs = `<div class="sbtabs sxtabs">${X.lists.map(l => `<button class="sbt sxt${l === pick ? ' on' : ''}" data-sxtab="${esc(l.id)}" title="${esc(l.title + ': ' + l.why + ' (' + l.total + ')')}">${esc(l.label)}<b>${l.total}</b></button>`).join('')}</div>`;
  const rows = pick.rows.map(r => {
    const tip = [r.t + (r.name ? ' · ' + r.name : '') + (r.sec ? ' · ' + r.sec : ''), r.value + (r.note ? ': ' + r.note : ''),
      [r.d1 != null ? 'day ' + (r.d1 > 0 ? '+' : '') + r.d1 + '%' : '', r.w1 != null ? 'week ' + (r.w1 > 0 ? '+' : '') + r.w1 + '%' : '', r.m1 != null ? 'month ' + (r.m1 > 0 ? '+' : '') + r.m1 + '%' : '', r.capB != null ? '$' + r.capB + 'B market value' : ''].filter(Boolean).join(', '),
      'Click to open its chart.'].filter(Boolean).join('\n');
    return `<button class="sb sxw tone-${esc(r.tone)}" data-chart="${esc(r.t)}" data-sx="${esc(r.t)}" title="${esc(tip)}"><i></i><span class="st">${esc(r.t)}</span>` +
      `<span class="sn">${esc(r.name)}</span><span class="sv">${esc(r.value)}</span>${r.note ? `<span class="ss">${esc(r.note)}</span>` : ''}</button>`;
  }).join('');
  const empty = rows ? '' : '<div class="wsub quiet">No large S&P 500 stock fits this screen today.</div>';
  const more = pick.total > pick.rows.length ? `<div class="wsub quiet">${pick.total - pick.rows.length} more fit this screen.</div>` : '';
  return `<div class="wsub" title="${esc((X.rule ? 'Screened: ' + X.rule + '. ' : '') + (X.note || '') + (X.asOf ? ' Prices to ' + X.asOf + '.' : ''))}">S&P 500 screens${X.asOf ? `<em class="sxd">${esc(X.asOf)}</em>` : ''}</div>` +
    tabs + `<div class="wsub quiet">${esc(pick.why)}</div>` + rows + empty + more;
}
function watchSectionHtml() {
  const w = S.watch;
  const mk = marketsHtml();
  if ((!w || !w.readings || !w.readings.length) && !mk) return '';
  if (!w || !w.readings) return sectionHtml('_watch', 'Watch', 'gauge', [], { keepEmpty: true, count: 0, top: mk });
  const rows = w.readings.map(r => `<button class="wr tone-${esc(r.tone || 'none')}${r.flash ? ' wflash wf' + Math.min(4, r.flash | 0) : ''}" data-href="${esc(r.href)}" title="${esc([r.tip, r.detail, r.asOf ? 'Engine output ' + ago(r.asOf) : ''].filter(Boolean).join('\n'))}">` +
    `<i></i><span class="wt">${esc(r.title)}</span><span class="wv">${esc(r.value)}</span></button>`).join('');
  const cz = w.readings.find(r => r.id === 'crisis' && Array.isArray(r.areas) && r.areas.length);
  const stress = cz ? crisisAreasHtml(cz) : '';
  const wb = w.readings.find(r => r.id === 'world' && Array.isArray(r.bars) && r.bars.length);
  const breadth = wb ? worldBreadthHtml(wb) : '';
  const ro = w.readings.find(r => r.id === 'outlook' && Array.isArray(r.cols) && r.cols.length === 3);
  const outlook = ro ? outlookHtml(ro) : '';
  const recent = (w.log || []).slice(0, 3).map(c => `<button class="wc" data-href="${esc(c.href)}" title="${esc(c.title + ': ' + c.from + ' to ' + c.to + ', ' + new Date(c.at).toLocaleString())}">` +
    `<span>${esc(c.title)}</span> ${esc(c.from)} → <b>${esc(c.to)}</b><em>${esc(ago(c.at))}</em></button>`).join('');
  const changed = recent ? `<div class="wsub">What changed</div>${recent}` : '<div class="wsub quiet">No changes since the app started watching.</div>';
  const foot = `<div class="wfoot"><button data-wact="alerts" title="Choose which changes show a Windows toast, and release reminders">Alerts</button><button data-wact="refresh" title="Read the engines again now">Refresh</button>${w.at ? `<em title="${esc(new Date(w.at).toLocaleString())}">read ${esc(ago(w.at))}</em>` : ''}</div>`;
  return sectionHtml('_watch', 'Watch', 'gauge', [], { keepEmpty: true, count: w.readings.length, top: mk + rows + stress + outlook + breadth + momentumHtml() + spxScreensHtml() + changed + foot });
}
// "US · consensus 0% · previous 0.2%" -> "cons 0% · prev 0.2%"
function consPrev(sub) {
  const c = /consensus ([^·]+)/i.exec(sub || ''), p = /previous ([^·]+)/i.exec(sub || '');
  return [c ? 'cons ' + c[1].trim() : '', p ? 'prev ' + p[1].trim() : ''].filter(Boolean).join(' · ');
}
function upcomingSectionHtml() {
  const w = S.watch;
  const list = (w && w.upcoming) || [];
  if (!list.length) return '';
  const scope = (w && w.remindScope) || 'us';
  const rows = list.slice(0, 8).map(e => {
    const when = e.at != null ? clock(e.at) : dayOnly(e.date);
    const soon = e.at != null && e.at - Date.now() < 3600000 && e.at > Date.now() - 1800000;
    const cp = consPrev(e.subtitle);
    const tip = [e.title, e.subtitle, e.at != null ? new Date(e.at).toLocaleString() : 'time not listed', e.chart ? `Click to chart ${e.chartWhat || e.chart}.` : 'Click for the calendar.'].filter(Boolean).join('\n');
    return `<button class="ev${soon ? ' soon' : ''}${cp ? ' two' : ''}" ${e.chart ? `data-chart="${esc(e.chart)}"` : 'data-href="/econ-calendar.html"'} title="${esc(tip)}">` +
      `<span class="et">${esc(when)}</span><span class="en">${esc(e.title)}${cp ? `<em>${esc(cp)}</em>` : ''}</span>${e.country && e.country !== 'US' ? `<span class="ec">${esc(e.country)}</span>` : ''}${e.chart ? '<span class="ech" aria-hidden="true">↗</span>' : ''}</button>`;
  }).join('');
  const note = (scope === 'off' ? 'Reminders are off.' : `A toast 15 minutes before each ${scope === 'us' ? 'US release and Fed decision' : 'release'} with a time.`) + ' Click one to chart it.';
  const links = '<div class="wfoot"><button data-href="/econ-calendar.html" class="evl">Economic calendar</button><button data-href="/catalyst-calendar.html" class="evl">All catalysts</button></div>';
  return sectionHtml('_upcoming', 'Coming up', 'clock', [], { keepEmpty: true, count: list.length, top: rows + `<div class="wsub quiet">${esc(note)}</div>` + links });
}
// Price alerts: checked by the app every minute in the background, including the alerts saved in chart.html.
function pxText(v) {
  if (v == null || !isFinite(v)) return '';
  const a = Math.abs(v), d = a >= 1 ? 2 : a >= 0.01 ? 4 : 6;
  return v.toLocaleString([], { minimumFractionDigits: d, maximumFractionDigits: d });
}
function alertsSectionHtml() {
  const st = S.alerts || { alerts: [] };
  const list = (st.alerts || []).slice().sort((a, b) => (a.fired - b.fired) || ((b.firedAt || 0) - (a.firedAt || 0)) || (Math.abs(a.away == null ? 1e9 : a.away) - Math.abs(b.away == null ? 1e9 : b.away)));
  const open = list.filter(a => !a.fired).length;
  const rows = list.map(a => {
    let sub;
    if (a.fired) sub = `hit ${pxText(a.firedPx)}${a.firedAt ? ' · ' + clock(a.firedAt) : ''}${a.firedBy === 'chart' ? ' · on the chart' : ''}`;
    else if (!a.watchable) sub = 'no live price for this symbol';
    else if (a.px != null) sub = `now ${pxText(a.px)}${a.away != null ? ' · ' + Math.abs(a.away).toFixed(a.away && Math.abs(a.away) < 10 ? 1 : 0) + '% away' : ''}`;
    else sub = 'waiting for the first price';
    const tone = a.fired ? 'hit' : !a.watchable ? 'none' : a.away != null && Math.abs(a.away) < 1 ? 'near' : 'open';
    const tip = [a.text, sub, a.from === 'chart' ? 'Saved on the chart.' : 'Made in the app.', 'Click to open its chart.'].join('\n');
    return `<div class="pa tone-${tone}" data-pa="${esc(a.id)}" data-sym="${esc(a.sym)}" role="button" tabindex="0" title="${esc(tip)}">` +
      `<i></i><span class="pt">${esc(a.fired ? '✓ ' + a.text : a.text)}</span><span class="ps">${a.from === 'chart' ? '<em>chart</em>' : ''}${esc(sub)}</span>` +
      `<button class="pax" title="Delete this alert">${X_ICON}</button></div>`;
  }).join('');
  const q = S.paAsk;
  const form = q ? `<form class="paask"><input id="pa-sym" maxlength="32" placeholder="Symbol" autocomplete="off" value="${esc(q.sym || '')}">` +
    `<select id="pa-dir" title="When to tell you"><option value="">crosses</option><option value="above">rises above</option><option value="below">falls below</option></select>` +
    `<input id="pa-px" inputmode="decimal" placeholder="Price" autocomplete="off" value="${q.px != null ? esc(String(+q.px.toPrecision(6))) : ''}"><button type="submit">Add</button></form>` : '';
  const empty = !list.length && !q ? '<div class="wsub quiet">No alerts yet. Alerts you set on the chart show here too.</div>' : '';
  const foot = q ? '' : `<div class="wfoot"><button data-wact="pa-new" title="Get a Windows toast when a price reaches a level">+ New</button>${list.some(a => a.fired) ? '<button data-wact="pa-clear" title="Remove the alerts that were hit">Clear hit</button>' : ''}<button data-wact="pa-check" title="Check the prices now${st.at ? '. Last checked ' + esc(ago(st.at)) : ''}. The app checks every minute.">Check</button></div>`;
  return sectionHtml('_alerts', 'Price alerts', 'bell', [], { keepEmpty: true, open: !!q, count: open, top: rows + empty + form + foot });
}
// This stock: what the engines say about the symbol on the chart in view. Each row opens the page with the full read.
// '2026-12-11 05:50:26' (US Eastern, as the news engine writes it) -> 'Dec 11'
function newsAge(d) {
  const m = /^(\d{4})-(\d{2})-(\d{2})/.exec(String(d || ''));
  return m ? new Date(+m[1], +m[2] - 1, +m[3]).toLocaleDateString('en-US', { month: 'short', day: 'numeric' }) : '';
}
// Price, industry and fundamentals for the stock or fund on the chart (src/main/stockread.js).
function usd(v) {
  if (v == null) return '–';
  const a = Math.abs(v), sg = v < 0 ? '−' : '';
  if (a >= 1e12) return `${sg}$${(a / 1e12).toFixed(2)}T`;
  if (a >= 1e9) return `${sg}$${(a / 1e9).toFixed(1)}B`;
  if (a >= 1e6) return `${sg}$${(a / 1e6).toFixed(0)}M`;
  return `${sg}$${Math.round(a).toLocaleString()}`;
}
const pct1 = (v, plus) => (v == null ? '–' : `${plus && v > 0 ? '+' : v < 0 ? '−' : ''}${Math.abs(v).toFixed(Math.abs(v) >= 100 ? 0 : 1)}%`);
const ptsTxt = (v) => (v == null ? '–' : `${v > 0 ? '+' : v < 0 ? '−' : '±'}${Math.abs(v).toFixed(1)} pts`);
const toneOf = (v, good, bad) => (v == null ? '' : v >= good ? 'up' : v <= bad ? 'dn' : '');
function cellsHtml(cells, cols) {
  return `<div class="src${cols === 3 ? ' c3' : cols === 5 ? ' c5' : cols === 2 ? ' c2' : ''}">${cells.filter(Boolean).map(([k, v, cls, tip]) => `<span class="srcc" title="${esc(tip || '')}"><em>${esc(k)}</em><b class="${cls || ''}">${esc(v)}</b></span>`).join('')}</div>`;
}
function rangeHtml(p) {
  const r = p.range;
  if (!r || r.hi == null || r.lo == null || r.hi <= r.lo) return '';
  const at = (v) => Math.max(0, Math.min(100, (v - r.lo) / (r.hi - r.lo) * 100));
  const mark = (v, cls, label) => (v == null ? '' : `<i class="${cls}" style="left:${at(v).toFixed(1)}%" title="${esc(label)}"></i>`);
  const tip = `52-week range ${r.lo} to ${r.hi}. Last ${p.last}` + (r.ma50 != null ? `, 50-day ${r.ma50}` : '') + (r.ma200 != null ? `, 200-day ${r.ma200}` : '') + '.';
  return `<div class="srr" title="${esc(tip)}"><span>${esc(String(r.lo))}</span><div class="srrt">${mark(r.ma200, 'm200', '200-day ' + r.ma200)}${mark(r.ma50, 'm50', '50-day ' + r.ma50)}${mark(p.last, 'px', 'Last ' + p.last)}</div><span>${esc(String(r.hi))}</span></div>` +
    `<div class="srleg"><i class="px"></i>price <i class="m50"></i>50-day <i class="m200"></i>200-day, on its 52-week range</div>`;
}
// The stock against its industry, its industry fund and the S&P 500 (data/stock-compare/t/<T>.json).
const cap1 = (x) => { x = String(x || ''); return x.charAt(0).toUpperCase() + x.slice(1); };
const HOLD_TONE = { stock: 'good', fund: 'warn', sp500: 'none' };
function compareVerdictHtml(c) {
  const v = c && c.verdict;
  if (!v) return '';
  const name = v.choice === 'stock' ? c.t : v.hold;
  const lst = (arr, tone) => (arr || []).slice(0, 4).map(x => `<div class="mks tone-${tone}">${esc(cap1(x))}</div>`).join('');
  const tip = `Stock against its fund: ${v.stock_score >= 0 ? '+' : ''}${v.stock_score} from ${v.measures.stock_vs_fund} measures. Fund against the S&P 500: ${v.fund_score >= 0 ? '+' : ''}${v.fund_score} from ${v.measures.fund_vs_sp500}.\n${v.caveat}\nScored after the close of ${c.as_of}.`;
  let h = `<div class="srh" title="${esc(tip)}"><span>Stock, fund or S&amp;P 500</span><span class="mkt tone-${HOLD_TONE[v.choice] || 'none'}">${esc(name)}</span></div>`;
  h += `<div class="srl srv" title="${esc(tip)}">${esc(v.line)}</div>`;
  const pro = lst(v.for_stock, 'good'), con = lst(v.against_stock, 'bad');
  if (pro || con) h += `<div class="mksh">${esc(c.t)} against ${esc((c.fund && c.fund.t) || 'its fund')}</div>${pro}${con}`;
  const fp = lst(v.for_fund, 'good'), fc = lst(v.against_fund, 'bad');
  if ((fp || fc) && c.fund) h += `<div class="mksh">${esc(c.fund.t)} against the S&amp;P 500</div>${fp}${fc}`;
  h += `<div class="srl quiet">${esc(v.caveat)}</div>`;
  return h;
}
const WIN_KEYS = [['w1', '1 wk'], ['m1', '1 mo'], ['q1', '1 qtr'], ['m6', '6 mo'], ['y1', '1 yr']];
function shareWindowsHtml(c) {
  const sh = c && c.shares;
  if (!sh || !sh.windows) return '';
  const cells = WIN_KEYS.map(([k, label]) => {
    const v = sh.windows[k], fresh = sh.new_count_in ? sh.new_count_in[k] : null;
    const base = sh.base && sh.base[k];
    const tip = v == null ? 'No filed count that far back' : `Shares outstanding against the count ${k === 'w1' || k === 'm1' ? 'known ' + label.replace('1 ', 'a ') + ' ago' : 'at ' + base}` + (fresh === false ? '. No newer count was filed in that time.' : '.');
    const txt = v == null ? '–' : fresh === false ? 'no new count' : `${v > 0 ? '+' : v < 0 ? '−' : '±'}${Math.abs(v).toFixed(2)}%`;
    return [label, txt, v == null || fresh === false ? '' : v < -0.25 ? 'up' : v > 0.25 ? 'dn' : '', tip];
  });
  const nw = sh.newest || {};
  return cellsHtml(cells, 5) + `<div class="srl quiet" title="${esc(sh.note || '')}">Newest count ${nw.count ? (nw.count / 1e6).toLocaleString('en-US', { maximumFractionDigits: 0 }) + 'M' : '–'} at ${esc(nw.end || '–')}, filed ${esc(nw.filed || '–')}. Up means dilution, down means buybacks.</div>`;
}
function vsCell(c, key, label, kind, tip, lowerIsBetter) {
  const x = (c.vs_industry || {})[key];
  if (!x) return null;
  const [mine, theirs, gap] = x;
  const f = (v) => (v == null ? '–' : kind === 'ratio' ? v.toFixed(1) : pct1(v, kind === 'growth'));
  const g = gap == null ? '' : kind === 'ratio' ? ` (${gap > 0 ? '+' : gap < 0 ? '−' : '±'}${Math.abs(gap).toFixed(0)}%)` : ` (${ptsTxt(gap)})`;
  const good = gap == null ? '' : lowerIsBetter ? (gap <= -15 ? 'up' : gap >= 30 ? 'dn' : '') : (gap >= 5 ? 'up' : gap <= -5 ? 'dn' : '');
  return [label, `${f(mine)} vs ${f(theirs)}`, good, `${tip}. ${c.t} ${f(mine)}, ${c.group.level} ${f(theirs)}${g}.`];
}
function compareIndustryHtml(c) {
  if (!c || !c.industry_avg) return '';
  const a = c.industry_avg, rk = c.rank || {}, g = c.group || {};
  const lead = rk.leader ? 'a leader' : rk.rank && rk.of && rk.rank > rk.of * 0.5 ? 'in the smaller half' : 'mid pack';
  const tip = `${a.n} stocks in the ${g.name} ${g.level}, worth ${usd(a.cap)} together. The average is the ${g.level}'s stocks combined: total value over total earnings or sales, the way a fund that holds them by size adds up.`;
  let h = `<div class="srh" title="${esc(tip)}"><span>Against its ${esc(g.level)}</span><em>${esc(g.name)}</em></div>`;
  h += `<div class="srl"><b>${esc(cap1(c.size || ''))}</b>, number ${rk.rank || '–'} of ${rk.of || '–'} by value (${rk.share_pct != null ? rk.share_pct + '% of the ' + esc(g.level) + "'s value" : '–'}): ${lead}</div>`;
  h += cellsHtml([
    vsCell(c, 'pe', 'P/E', 'ratio', 'Price over earnings, last four quarters', true),
    vsCell(c, 'ps', 'P/S', 'ratio', 'Market value over sales, last four quarters', true),
    vsCell(c, 'pfcf', 'P/FCF', 'ratio', 'Market value over free cash flow, last four quarters', true),
    vsCell(c, 'rev_growth', 'Sales 12m', 'growth', 'Sales growth, last four quarters against the four before'),
    vsCell(c, 'eps_q_yoy', 'EPS qtr', 'growth', 'Latest quarter EPS against a year before; the industry figure is the median stock'),
    vsCell(c, 'net', 'Margin', 'pct', 'Net margin'),
    vsCell(c, 'ret_m6', 'Return 6m', 'growth', 'Price return over 6 months; the industry figure is weighted by size'),
    vsCell(c, 'ret_y1', 'Return 1y', 'growth', 'Price return over a year; the industry figure is weighted by size'),
  ], 2);
  const peers = (c.peers || []).map(p => `<button class="srp" data-chart="${esc(p.t)}" title="${esc(`${p.n}: ${usd(p.mcap)}; P/E ${p.pe != null ? p.pe : '–'}, P/S ${p.ps != null ? p.ps : '–'}, sales ${pct1(p.rev_growth, true)}, margin ${pct1(p.net)}, 1 year ${pct1(p.y1, true)}, shares ${pct1(p.sh_y1, true)}. Click to open its chart.`)}"><b>${esc(p.t)}</b><span>${esc(usd(p.mcap))}</span><span class="${p.y1 == null ? '' : p.y1 >= 0 ? 'up' : 'dn'}">${esc(pct1(p.y1, true))}</span></button>`).join('');
  if (peers) h += `<div class="mksh">Largest peers, 1-year return</div><div class="srps">${peers}</div>`;
  const F = c.fund;
  if (F && F.vs_sp500) h += `<div class="srl" title="The fund's return minus the S&amp;P 500's (SPY) over the same days">${esc(F.t)} against the S&amp;P 500: 1 month ${ptsTxt(F.vs_sp500.m1)}, 6 months ${ptsTxt(F.vs_sp500.m6)}, 1 year ${ptsTxt(F.vs_sp500.y1)}${F.trend ? '; ' + esc(F.trend.label === 'up' ? 'rising' : F.trend.label === 'down' ? 'falling' : 'sideways') : ''}</div>`;
  if (c.vs_fund) h += `<div class="srl" title="${esc(c.t)}'s return minus its fund's">${esc(c.t)} against ${esc((F && F.t) || 'its fund')}: 6 months ${ptsTxt(c.vs_fund.m6)}, 1 year ${ptsTxt(c.vs_fund.y1)}</div>`;
  return h;
}
function compareRetailHtml(c) {
  const r = c && c.retail;
  if (!r || !r.read) return '';
  const tone = /rising/.test(r.read.level) ? 'warn' : r.read.level === 'falling' ? 'none' : 'none';
  let h = `<div class="srh" title="${esc(r.read.note + '\n' + r.sources)}"><span>Retail attention</span><span class="mkt tone-${tone}">${esc(r.read.level)}</span></div>`;
  h += `<div class="srl">${esc(r.read.line)}</div>`;
  h += (r.read.parts || []).map(x => `<div class="mks">${esc(cap1(x))}</div>`).join('');
  const w = r.wikipedia && r.wikipedia.weekly;
  if (w && w.length > 8) {
    const vals = w.map(x => x[1] || 0), mx = Math.max(...vals) || 1;
    const bars = vals.map((v, i) => `<i style="height:${Math.max(4, v / mx * 100).toFixed(0)}%" title="${esc('Week of ' + w[i][0] + ': ' + Math.round(v).toLocaleString() + ' views a day')}"></i>`).join('');
    h += `<div class="mksh">Wikipedia views a day, weekly, past year</div><div class="srspark">${bars}</div>`;
  }
  h += `<div class="srl quiet">${esc(r.read.note)}</div>`;
  return h;
}
// What kind of stock it is, its record and run, and what history says in conditions like now (stockodds.js).
const VTONE = { FAVORS: 'good', AGAINST: 'bad', MIXED: 'warn', TOO_FEW: 'none' };
const VWORD = { FAVORS: 'favors holding', AGAINST: 'against holding', MIXED: 'mixed', TOO_FEW: 'too few cases' };
function oddsRow(label, st, tip, chart) {
  const c = (h) => {
    const x = st && st[h];
    if (!x || !x.n) return '<span>–</span>';
    return `<span class="${x.median >= 0 ? 'up' : 'dn'}" title="${esc(`Median ${pct1(x.median, true)}; middle half ${pct1(x.p25, true)} to ${pct1(x.p75, true)}; up ${Math.round(x.up * 100)}% of ${x.n} months${x.episodes != null ? ' in ' + x.episodes + ' separate episodes' : ''}`)}">${esc(pct1(x.median, true))}<i>${Math.round(x.up * 100)}%</i></span>`;
  };
  return `<div class="pfo${chart ? ' go' : ''}"${chart ? ` data-chart="${esc(chart)}"` : ''} title="${esc(tip)}"><b>${esc(label)}</b>${c('1m')}${c('3m')}${c('12m')}</div>`;
}
function profileHtml(P) {
  if (!P) return '';
  let h = '';
  const tv = P.types || [];
  h += `<div class="srh" title="${esc('From its size, industry rank, profits, sales growth, dividend, swings and trading history. The kind it is read through below: ' + (P.categoryOdds ? P.categoryOdds.label + ' (' + P.categoryOdds.readThrough + ')' : 'none yet') + '.')}"><span>What kind of stock</span>${P.categoryOdds ? `<em>read as ${esc(P.categoryOdds.label.toLowerCase())}</em>` : ''}</div>`;
  if (tv.length) h += `<div class="pft">${tv.map(x => `<span class="pfc pf-${esc(x.id)}" title="${esc(x.why || '')}">${esc(x.label)}</span>`).join('')}</div>`;
  const H = P.history;
  if (H) {
    const tip = `Price only, from monthly closes since ${H.since}. Best 12 months ${H.best12 ? pct1(H.best12.pct, true) + ' to ' + H.best12.to : '–'}; worst ${H.worst12 ? pct1(H.worst12.pct, true) + ' to ' + H.worst12.to : '–'}. Up in ${H.upYears != null ? Math.round(H.upYears * 100) : '–'}% of all 12-month spans.`;
    h += `<div class="srh" title="${esc(tip)}"><span>Its record, a year on average</span><em>since ${esc(H.since)}</em></div>`;
    h += cellsHtml([
      ['1 yr', pct1(H.y1, true), toneOf(H.y1, 0.01, -0.01), 'Return over the last 12 months'],
      ['3 yr', H.y3 == null ? '–' : pct1(H.y3, true), toneOf(H.y3, 0.01, -0.01), 'A year on average over 3 years'],
      ['5 yr', H.y5 == null ? '–' : pct1(H.y5, true), toneOf(H.y5, 0.01, -0.01), 'A year on average over 5 years'],
      ['10 yr', H.y10 == null ? '–' : pct1(H.y10, true), toneOf(H.y10, 0.01, -0.01), 'A year on average over 10 years'],
      ['All', pct1(H.sinceStart, true), toneOf(H.sinceStart, 0.01, -0.01), `A year on average since ${H.since} (${H.years} years); ${pct1(H.total, true)} in all`],
    ], 5);
    h += `<div class="srl">Deepest fall <b class="dn">${esc(pct1(H.maxDrawdown.pct, true))}</b> (${esc(H.maxDrawdown.from || '–')} to ${esc(H.maxDrawdown.to || '–')}); now ${H.offHigh >= -0.5 ? '<b class="up">at its high</b>' : `<b class="dn">${esc(pct1(H.offHigh, true))}</b> under its high`}</div>`;
  }
  const R = P.run;
  if (R && R.now) {
    const n = R.now, T = R.typical || {};
    const tip = `A run starts at a low after a fall of ${R.dropPct}% or more and ends at the peak before the next such fall. ${T.n || 0} finished runs since it listed. Room left is how far a typical past run went beyond where this one stands; it is what past runs did, not a target.`;
    h += `<div class="srh" title="${esc(tip)}"><span>How far it has run</span>${n.falling ? '<span class="mkt tone-bad">in a fall</span>' : ''}</div>`;
    if (n.falling) h += `<div class="srl">Down <b class="dn">${esc(pct1(n.offPeak, true))}</b> from its peak; ${esc(pct1(n.gain, true))} off the low of ${esc(n.from)}.</div>`;
    else h += `<div class="srl">Up <b class="up">${esc(pct1(n.gain, true))}</b> since its low of ${esc(n.from)} (${n.months} months)${n.offPeak < -0.5 ? `, ${esc(pct1(n.offPeak, true))} under the run's peak` : ''}.</div>`;
    if (T.n) h += `<div class="srl">Its ${T.n} past runs: usually <b>${esc(pct1(T.medianGain, true))}</b> over ${T.medianMonths} months; the bigger quarter went past ${esc(pct1(T.p75Gain, true))}.</div>`;
    if (R.room) h += `<div class="srl">${R.room.toMedian > 0 ? `Room left if this run is a typical one: <b class="up">${esc(pct1(R.room.toMedian, true))}</b>; if a big one: ${esc(pct1(R.room.toP75, true))}.` : R.room.toP75 > 0 ? `Already past its typical run; a big one would add <b>${esc(pct1(R.room.toP75, true))}</b> more.` : `Already bigger than ${R.room.biggerShare > 0 ? Math.round((1 - R.room.biggerShare) * 100) + '% of' : 'all'} its past runs.`}</div>`;
    else if (T.n && T.n < 3 && !n.falling) h += `<div class="srl quiet">Too few finished runs to say how much room is left.</div>`;
  }
  const C = P.conditions;
  if (C) {
    const on = (C.readings || []).map(x => `${x.label}: ${x.text}`).join('\n');
    h += `<div class="srh" title="${esc(`Conditions in ${C.month}:\n${on}\n\nSimilar months: ${C.similar.months} (${C.similar.episodes} separate episodes since 1990), differing from today on at most ${C.similar.differ_at_most} of the seven readings.`)}"><span>In conditions like now</span><span class="mkt tone-${VTONE[P.overall] || 'none'}">${esc(VWORD[P.overall] || '')}</span></div>`;
    h += `<div class="srl srv">${esc(P.line)}</div>`;
    h += `<div class="pfo hd"><b></b><span>1 month</span><span>1 quarter</span><span>1 year</span></div>`;
    if (P.own) h += oddsRow(P.symbol, P.own.similar, `${P.symbol} after past months like now. Median return, and the share of times it was up. Every month since it listed: 1 year median ${pct1(P.own.all['12m'].median, true)}, up ${P.own.all['12m'].up != null ? Math.round(P.own.all['12m'].up * 100) : '–'}%.`);
    [P.categoryOdds, P.sectorOdds, P.marketOdds].filter(Boolean).forEach(c => {
      h += oddsRow(c.label, c.similar, `${c.label}, read through the ${c.readThrough}, since ${c.since}. After past months like now. Every month since 1990: 1 year median ${pct1(c.all['12m'].median, true)}, up ${c.all['12m'].up != null ? Math.round(c.all['12m'].up * 100) : '–'}%. ${c.verdictText}`);
    });
    const rc = P.categoryOdds && P.categoryOdds.record;
    if (rc && rc.favors && rc.favors.n) h += `<div class="srl quiet" title="${esc('The same 1-year call made every month since ' + rc.from + ' with only the data known then, scored against the following year.')}">Since ${esc(rc.from.slice(0, 4))}, when history favored ${esc(P.categoryOdds.label.toLowerCase())}, the next year was up ${Math.round(rc.favors.right * 100)}% of the time (${pct1(rc.favors.avg_next_year_pct, true)} average); holding through every month, up ${Math.round(rc.base_up * 100)}% (${pct1(rc.base_avg_pct, true)}).${rc.against && rc.against.n ? ` When it was against, the next year fell ${Math.round(rc.against.right * 100)}% of the time.` : ''}</div>`;
    h += `<div class="srl quiet">${esc(P.note)}</div>`;
  }
  return h;
}
// Symbol card at the top of This stock, laid out like TradingView's details panel: big price and day change,
// today's volume against its 30-day average, the day's range and the 52-week range, each with a marker.
const volTxt = (v) => (v == null ? '–' : v >= 1e9 ? (v / 1e9).toFixed(2) + 'B' : v >= 1e6 ? (v / 1e6).toFixed(2) + 'M' : v >= 1e3 ? (v / 1e3).toFixed(1) + 'K' : String(Math.round(v)));
function cardBar(label, lo, hi, at, loTxt, hiTxt, tip) {
  if (lo == null || hi == null || hi <= lo || at == null) return '';
  const x = Math.max(0, Math.min(100, (at - lo) / (hi - lo) * 100));
  return `<div class="scb" title="${esc(tip)}"><div class="scbl"><span>${esc(loTxt)}</span><em>${esc(label)}</em><span>${esc(hiTxt)}</span></div><div class="scbt"><b style="width:${x.toFixed(1)}%"></b><i style="left:${x.toFixed(1)}%"></i></div></div>`;
}
function symbolCardHtml(sym, c) {
  if (!c || c.last == null) return '';
  const up = c.chg > 0, dn = c.chg < 0, cls = up ? 'up' : dn ? 'dn' : '';
  const sg = (v) => (v > 0 ? '+' : v < 0 ? '−' : '') + Math.abs(v).toFixed(2);
  let h = `<div class="sycard"><div class="syt"><b>${esc(sym)}</b><span class="quiet">daily close ${esc(c.asOf)}</span></div>`;
  h += `<div class="syp"><b>${esc(c.last.toFixed(2))}</b><span class="${cls}">${sg(c.chg)} ${sg(c.chgPct)}%</span></div>`;
  if (c.vol != null && c.avg30 != null) {
    const r = c.vol / c.avg30, w = Math.min(100, r / 2 * 100);
    h += `<div class="scb" title="${esc('Volume on ' + c.asOf + ': ' + volTxt(c.vol) + ', ' + r.toFixed(2) + ' times the 30-day average of ' + volTxt(c.avg30) + '. The mark is the average.')}"><div class="scbl"><span>Volume ${esc(volTxt(c.vol))}</span><em>${r >= 1.5 ? 'heavy' : r <= 0.6 ? 'light' : 'normal'}</em><span>Avg 30D ${esc(volTxt(c.avg30))}</span></div><div class="scbt vol"><b class="${r >= 1 ? 'hi' : ''}" style="width:${w.toFixed(1)}%"></b><i style="left:50%"></i></div></div>`;
  }
  const d = c.day || {};
  h += cardBar("Day's range", d.l, d.h, c.last, d.l != null ? d.l.toFixed(2) : '', d.h != null ? d.h.toFixed(2) : '', `Day's range ${d.l} to ${d.h}, opened at ${d.o}. Last ${c.last}.`);
  const w = c.wk52 || {};
  h += cardBar('52 wk range', w.lo, w.hi, c.last, w.lo != null ? w.lo.toFixed(2) : '', w.hi != null ? w.hi.toFixed(2) : '', `52-week range ${w.lo} to ${w.hi}. Last ${c.last}, ${w.offHigh}% from the high.`);
  return h + '</div>';
}
function stockReadHtml(b) {
  const R = S.stockRead;
  if (!R || R.symbol !== b.symbol || R.empty) return '';
  let h = symbolCardHtml(R.symbol, R.card);
  const CMP = R.compare;
  if (CMP) h += compareVerdictHtml(CMP);
  if (R.profile) h += profileHtml(R.profile);
  const p = R.price;
  if (p) {
    const tr = p.trend;
    h += `<div class="srh"><span>Price and trend</span>${tr ? `<span class="mkt tone-${esc(tr.tone)}" title="${esc(tr.label + ' trend: ' + tr.why + '.')}">${esc(tr.label)}</span>` : ''}</div>`;
    h += chgGrid(p.chg, false);
    if (p.vsSpx && (p.vsSpx.m != null || p.vsSpx.y != null)) h += `<div class="srl" title="Its return minus the S&P 500's (SPY) over the same days">Against the S&P 500: month ${ptsTxt(p.vsSpx.m)}, quarter ${ptsTxt(p.vsSpx.q)}, year ${ptsTxt(p.vsSpx.y)}</div>`;
    h += rangeHtml(p);
    if (tr) h += `<div class="srl"><b class="${tr.vs200 >= 0 ? 'up' : 'dn'}">${tr.vs200 >= 0 ? 'Above' : 'Below'} the 200-day by ${pct1(Math.abs(tr.vs200))}</b>, which is ${tr.rising200 ? 'rising' : 'falling'}; the 50-day is ${tr.ma50 > tr.ma200 ? 'above' : 'below'} it</div>`;
    else if (p.range && p.range.ma200 == null) h += '<div class="srl quiet">Not enough history yet for a 200-day average.</div>';
    if (p.cross) h += `<div class="srl"><b class="${p.cross.kind === 'golden' ? 'up' : 'dn'}">${p.cross.kind === 'golden' ? 'Golden cross' : 'Death cross'}</b> ${p.cross.date ? `on ${esc(p.cross.date)} (${p.cross.barsAgo} trading days ago)` : '(the 50-day has been ' + (p.cross.kind === 'golden' ? 'above' : 'below') + ' the 200-day for all the bars read)'}</div>`;
    const pats = (p.patterns || []).map(x => `<div class="mks tone-${esc(x.tone)}" title="${esc(x.text + (x.reachPct != null ? '. On past charts since 1996, ' + x.reachPct + '% of these reached the target' + (x.medianBars ? ', in a median of ' + x.medianBars + ' trading days' : '') : '') + '. Same rules as the chart\'s Chart patterns study.')}">${esc(x.text)}${x.reachPct != null ? ` <span class="quiet">(${esc(String(x.reachPct))}% reach it)</span>` : ''}</div>`).join('');
    h += `<div class="mksh">Clear chart patterns now</div>` + (pats || '<div class="srl quiet">None live now: no double top or bottom, head and shoulders, ceiling, floor, Darvas box or Wyckoff range.</div>');
    if (p.vol) h += `<div class="srbar" title="${esc('20-day volatility, annualised: ' + p.vol.vol20 + '%. Higher than ' + p.vol.pctOfYear + '% of the last year\'s readings. Average daily range (ATR 14): ' + p.vol.atrPct + '% of price.')}"><span>Volatility ${p.vol.vol20}% a year, ${esc(p.vol.label)}</span><i><b class="${p.vol.pctOfYear >= 80 ? 'neg' : p.vol.pctOfYear <= 20 ? 'pos' : 'mid'}" style="width:${p.vol.pctOfYear}%"></b></i></div>`;
    const k = p.candles;
    if (k) {
      const tot = (k.sumGreen || 0) + (k.sumRed || 0), g = tot ? k.sumGreen / tot * 100 : 50;
      const word = k.winner === 'green' ? 'green candles are stronger' : k.winner === 'red' ? 'red candles are stronger' : 'green and red are even';
      h += `<div class="srbar" title="${esc(`Last ${k.bars} days: ${k.green} green and ${k.red} red candles. Average body ${k.avgGreen}% green, ${k.avgRed}% red; all bodies added up ${k.sumGreen}% green against ${k.sumRed}% red. Stronger means more than 15% larger in total.`)}"><span>Last ${k.bars} days: ${k.green} green, ${k.red} red; ${word}</span><i class="split"><b class="pos" style="width:${g.toFixed(0)}%"></b></i></div>`;
    }
    const signs = (p.signs || []).slice(0, 5).map(g => `<div class="mks tone-${esc(g.tone || 'none')}">${esc(g.text)}</div>`).join('');
    if (signs) h += `<div class="mksh">Early turn signs</div>${signs}`;
  }
  h += fundHoldingsHtml(R.holdings, R.symbol);
  const I = R.industry;
  if (I && !I.missing) {
    const tr = I.trend;
    const tip = [`${I.t}${I.name ? ' · ' + I.name : ''}: the fund that follows ${I.level === 'industry' ? 'the ' + I.industry + ' industry' : 'the ' + I.sector + ' sector'}.`, tr ? `${tr.label} trend: ${tr.why}.` : '', I.smart ? `Smart money on the fund: ${I.smart.verdict.toLowerCase()}${I.smart.score != null ? ', score ' + I.smart.score : ''}.` : '', 'Click to open its chart.'].filter(Boolean).join('\n');
    h += `<button class="srh srb" data-chart="${esc(I.t)}" title="${esc(tip)}"><span>${esc(I.t)} · ${esc(I.what)}</span>${tr ? `<span class="mkt tone-${esc(tr.tone)}">${esc(tr.label)}</span>` : ''}</button>`;
    if (I.chg) h += chgGrid(I.chg, false);
    const bits = [];
    if (I.vsSpx) bits.push(`Against the S&P 500: month ${ptsTxt(I.vsSpx.m)}, year ${ptsTxt(I.vsSpx.y)}`);
    if (I.smart) bits.push(`smart money ${I.smart.verdict.toLowerCase()}${I.smart.flow20 != null ? ', ' + (I.smart.flow20 >= 0 ? 'creations ' : 'redemptions ') + usd(Math.abs(I.smart.flow20)) + ' over 20 days' : ''}`);
    if (bits.length) h += `<div class="srl">${esc(bits.join('; '))}</div>`;
  }
  const F = R.fundamentals;
  if (F) {
    const tip = `From the company's own SEC filings, last four quarters to ${F.quarterEnd} (filed ${F.filed}). Price ${F.price}. Click for every year and quarter.`;
    h += `<button class="srh srb" data-href="/fundamentals-history.html?t=${esc(b.symbol)}" title="${esc(tip)}"><span>Valuation and growth</span><em>${esc(F.quarter)}</em></button>`;
    h += cellsHtml([
      ['P/E', F.pe != null ? F.pe.toFixed(1) : F.loss ? 'loss' : '–', '', 'Price over the last four quarters of diluted earnings per share' + (F.epsTtm != null ? ' ($' + F.epsTtm + ')' : '')],
      ['P/S', F.ps != null ? F.ps.toFixed(1) : '–', '', 'Market value over the last four quarters of revenue (' + usd(F.revTtm) + ')'],
      ['P/FCF', F.pfcf != null ? F.pfcf.toFixed(1) : '–', '', 'Market value over the last four quarters of free cash flow'],
      ['Value', usd(F.mcap), '', 'Price times shares outstanding'],
      ['Rev qtr', pct1(F.revQYoy, true), toneOf(F.revQYoy, 5, 0), 'Latest quarter against the same quarter a year before'],
      ['Rev 12m', pct1(F.revTtmYoy, true), toneOf(F.revTtmYoy, 5, 0), 'Last four quarters of revenue against the four before'],
      ['EPS qtr', pct1(F.epsQYoy, true), toneOf(F.epsQYoy, 5, 0), 'Latest quarter\'s diluted EPS against the same quarter a year before'],
      ['Margin', pct1(F.net), toneOf(F.net, 15, 0), `Net margin, latest quarter. Gross ${pct1(F.gross)}, operating ${pct1(F.operating)}.`],
    ]);
  }
  if (CMP) h += compareIndustryHtml(CMP);
  const Q = R.issuance;
  if (!Q && CMP && CMP.shares && CMP.shares.windows) h += `<div class="srh"><span>Share count</span>${CMP.shares.read ? `<span class="mkt tone-${/buy/.test(CMP.shares.read) ? 'good' : /dilut/.test(CMP.shares.read) ? 'bad' : 'warn'}">${esc(sentenceCase(CMP.shares.read))}</span>` : ''}</div>` + shareWindowsHtml(CMP);
  if (Q) {
    const tone = /SHRINK|BUYBACK/i.test(Q.read) ? 'good' : /DILUT|ISSU/i.test(Q.read) ? 'bad' : 'warn';
    const tip = `Share count and cash returned, from SEC filings through ${Q.through} (filed ${Q.filed}). Yields at the ${Q.priceDay} price. Click for the share flows desk.` + (Q.suspect ? ' The desk flags this company\'s figures as suspect.' : '');
    h += `<button class="srh srb" data-href="/share-flows-desk.html?t=${esc(b.symbol)}" title="${esc(tip)}"><span>Share count</span>${Q.read ? `<span class="mkt tone-${tone}">${esc(sentenceCase(Q.read))}</span>` : ''}</button>`;
    if (CMP) h += shareWindowsHtml(CMP);
    h += cellsHtml([
      ['Shares 1y', pct1(Q.shYoy, true), Q.shYoy == null ? '' : Q.shYoy < -0.5 ? 'up' : Q.shYoy > 0.5 ? 'dn' : '', `Share count change over a year (3-year yearly rate ${pct1(Q.sh3y, true)})`],
      ['Buybacks', usd(Q.buyback), '', 'Last twelve months'],
      ['Issued', usd(Q.issued), '', 'Stock sold by the company, last twelve months'],
      ['Stock pay', usd(Q.sbc), '', 'Stock-based pay, last twelve months'],
      ['Dividend', pct1(Q.divYield), '', 'Dividend yield: ' + usd(Q.div) + ' paid in twelve months'],
      ['Holder yld', pct1(Q.totalYield), '', 'Dividends plus net buybacks, as a share of market value'],
    ], 3);
    const ins = [Q.insiderBuy ? `insiders bought ${usd(Q.insiderBuy)}${Q.insiderBuyers ? ' (' + Q.insiderBuyers + ')' : ''}` : '', Q.insiderSell ? `sold ${usd(Q.insiderSell)}${Q.insiderSellers ? ' (' + Q.insiderSellers + ')' : ''}` : ''].filter(Boolean).join(', ');
    if (ins) h += `<div class="srl" title="Open-market insider trades (SEC Form 4) counted by the share flows desk">${esc(ins.charAt(0).toUpperCase() + ins.slice(1))}</div>`;
  }
  h += stockFundsHtml(R.etfs, R.symbol);
  if (CMP) h += compareRetailHtml(CMP);
  const O = R.offExchange;
  if (O) {
    const tip = `FINRA's weekly figures for the week of ${O.week}: ${O.off}% of the volume traded away from the exchanges. Dark pools (ATS) took ${O.ats}% (4-week average ${O.ats4w}%), so about ${O.retail}% filled with off-exchange market makers, where most retail orders go. FINRA does not say whether this volume was buying or selling.`;
    h += `<div class="srh" title="${esc(tip)}"><span>Retail flow</span><em>week of ${esc(O.week)}</em></div>`;
    h += `<div class="srbar" title="${esc(tip)}"><span>${O.retail != null ? `${O.retail}% filled off-exchange outside dark pools (mostly retail); dark pools ${O.ats}%${O.atsChg != null ? ' (' + (O.atsChg >= 0 ? '+' : '−') + Math.abs(O.atsChg) + ' pts)' : ''}` : `${O.off}% of volume off-exchange`}</span><i class="stack"><b class="ret" style="width:${O.retail != null ? O.retail : 0}%"></b><b class="ats" style="width:${O.ats || 0}%"></b></i></div>`;
  }
  return h ? `<div class="sr">${h}</div>` : '';
}
// A fund's holdings and a stock's funds (justhodl-etf-holdings). Each heading opens the ETF holdings desk on it.
function fundHoldingsHtml(H, sym) {
  if (!H) return '';
  const su = (v) => (v == null ? '–' : (v > 0 ? '+' : v < 0 ? '−' : '') + usd(Math.abs(v)));
  const tip = `Every line of ${sym}'s holdings file of ${H.asOf} (${H.source}). Click for the ETF holdings desk: every line, sectors, what it added and cut, overlap.`;
  let h = `<button class="srh srb" data-href="/etf-holdings-desk.html#f=${esc(encodeURIComponent(sym))}" title="${esc(tip)}"><span>Holdings</span><em>${esc(H.lines != null ? H.lines.toLocaleString('en-US') + ' lines' : '')}${H.top10 != null ? ' · top 10 ' + pct1(H.top10) : ''}</em></button>`;
  if (H.top.length) h += `<div class="srl" title="${esc('Largest lines by weight, file of ' + H.asOf)}">${H.top.map(x => `${esc(x.t || x.name)} ${pct1(x.w)}`).join(' · ')}</div>`;
  if (H.mix.length) {
    const top = Math.max(...H.mix.map(x => x.w || 0), 1);
    h += `<div class="mksh">Sector mix${H.mix.some(x => x.spx != null) ? ' against the S&amp;P 500' : ''}</div>` + H.mix.map(x => `<div class="srbar" title="${esc(x.name + ': ' + pct1(x.w) + (x.spx != null ? ', S&P 500 ' + pct1(x.spx) + ' (' + (x.diff >= 0 ? '+' : '−') + Math.abs(x.diff).toFixed(1) + ' pts)' : ''))}"><span>${esc(x.name)} ${pct1(x.w)}${x.diff != null ? ` <span class="${x.diff >= 0 ? 'up' : 'dn'}">${x.diff >= 0 ? '+' : '−'}${Math.abs(x.diff).toFixed(1)}</span>` : ''}</span><i><b class="mid" style="width:${(100 * (x.w || 0) / top).toFixed(0)}%"></b></i></div>`).join('');
  }
  const C = H.changes;
  if (C) {
    h += `<div class="mksh" title="${esc('Against its file of ' + C.since + ', beyond what its own inflows and outflows made it buy or sell')}">Since ${esc(C.since)}: bought ${esc(usd(C.bought))}, sold ${esc(usd(Math.abs(C.sold || 0)))}</div>`;
    if (C.adds.length) h += `<div class="srl"><b class="up">Added</b> ${C.adds.map(x => `${esc(x.t || x.name)} ${esc(su(x.usd))}`).join(' · ')}</div>`;
    if (C.cuts.length) h += `<div class="srl"><b class="dn">Cut</b> ${C.cuts.map(x => `${esc(x.t || x.name)} ${esc(su(x.usd))}`).join(' · ')}</div>`;
  }
  if (H.overlap.length) h += `<div class="srl" title="The smaller weight of every stock both funds hold, summed">Overlaps ${H.overlap.map(o => `${esc(o.t)} ${pct1(o.pct)}`).join(' · ')}</div>`;
  return h;
}
function stockFundsHtml(E, sym) {
  if (!E || !E.funds) return '';
  const su = (v) => (v == null ? '–' : (v > 0 ? '+' : v < 0 ? '−' : '') + usd(Math.abs(v)));
  const tip = `Every fund holding ${sym} in its newest holdings file, and what each did beyond its own flows. Click for the ETF holdings desk.`;
  let h = `<button class="srh srb" data-href="/etf-holdings-desk.html#s=${esc(encodeURIComponent(sym))}" title="${esc(tip)}"><span>ETFs holding it</span><em>${esc(E.funds + ' funds · ' + usd(E.val) + (E.out != null ? ' · ' + pct1(E.out) + ' of shares' : ''))}</em></button>`;
  if (E.aNetM1 != null) h += `<div class="srl" title="Active funds' own buying less selling against their files about a month back, in dollars at today's prices"><b class="${E.aNetM1 >= 0 ? 'up' : 'dn'}">Active funds ${E.aNetM1 >= 0 ? 'bought' : 'sold'} ${esc(usd(Math.abs(E.aNetM1)))}</b> in about a month: ${E.aAdd || 0} adding, ${E.aCut || 0} cutting</div>`;
  if (E.activeBuys.length) h += `<div class="srl"><b class="up">Buying</b> ${E.activeBuys.map(x => `${esc(x.t)} ${esc(su(x.month))}`).join(' · ')}</div>`;
  if (E.activeSells.length) h += `<div class="srl"><b class="dn">Selling</b> ${E.activeSells.map(x => `${esc(x.t)} ${esc(su(x.month))}`).join(' · ')}</div>`;
  if (E.holders.length) h += `<div class="srl" title="The S&amp;P 500 funds first, then the largest holders">Held by ${E.holders.map(x => `${esc(x.t)} ${esc(usd(x.val))}`).join(' · ')}</div>`;
  return h;
}
function sentenceCase(s) { s = String(s || '').replace(/_/g, ' ').toLowerCase(); return s.charAt(0).toUpperCase() + s.slice(1); }
function briefSectionHtml() {
  const b = S.brief;
  if (!b || !b.symbol) return '';
  const rows = (b.rows || []).map(r => {
    let value = r.value;
    if (r.id === 'earnings') value = `${r.reported ? 'Reported ' : ''}${dayOnly(r.date)}${r.session ? ', ' + r.session : ''}`;
    const tip = [r.title + ': ' + value, r.sub, r.tip, r.asOf ? 'As of ' + r.asOf : '', r.chart ? '' : 'Click to open the full read.'].filter(Boolean).join('\n');
    return `<button class="wr br tone-${esc(r.tone || 'none')}" data-brief="${esc(r.id)}" data-href="${esc(r.href)}"${r.chart ? ` data-chart="${esc(r.chart)}"` : ''} title="${esc(tip + (r.chart ? '\nCtrl+click for the page; click opens ' + r.chart + "'s chart." : ''))}">` +
      `<i></i><span class="wt">${esc(r.title)}</span><span class="wv">${esc(value)}</span>${r.sub ? `<span class="bs">${esc(r.sub)}</span>` : ''}</button>`;
  }).join('');
  const head = `<div class="bhead" title="${esc([b.name, b.sector].filter(Boolean).join(' · '))}"><b>${esc(b.symbol)}</b>${b.name ? `<span>${esc(b.name)}</span>` : ''}</div>`;
  const news = (b.news || []).map(n => `<button class="bn" data-url="${esc(n.url)}" title="${esc(n.title + '\n' + [n.source, n.date].filter(Boolean).join(' · ') + '\nOpens in your browser.')}"><span class="bnt">${esc(n.title)}</span><span class="bns">${esc([n.source, newsAge(n.date)].filter(Boolean).join(' · '))}</span></button>`).join('');
  const newsBlock = news ? `<div class="bnh">Headlines</div>${news}` : '';
  const empty = rows || news ? '' : `<div class="wsub quiet">The engines have no read on ${esc(b.symbol)} yet.</div>`;
  const title = b.kind === 'fund' ? 'This fund' : b.kind === 'market' ? 'This market' : 'This stock';
  const foot = `<div class="wfoot"><button data-wact="brief-alert" title="Set a price alert for ${esc(b.symbol)}">Price alert</button><button data-wact="brief-refresh" title="Read the engines again for ${esc(b.symbol)}">Refresh</button></div>`;
  const sr = stockReadHtml(b);
  return sectionHtml('_brief', title, 'engine', [], { keepEmpty: true, count: (b.rows || []).length, top: head + rows + sr + newsBlock + (sr ? '' : empty) + foot });
}
// Smart money boards: the engine's daily lists. A stock row opens its chart; Ctrl+click opens the engine's page on it.
function boardsSectionHtml() {
  const B = S.boards;
  if (!B || !B.boards || !B.boards.length) return '';
  const pick = B.boards.find(b => b.id === S.prefs.smBoard) || B.boards.find(b => b.rows.length) || B.boards[0];
  const tabs = `<div class="sbtabs">${B.boards.map(b => `<button class="sbt${b === pick ? ' on' : ''}" data-sboard="${esc(b.id)}" title="${esc(b.title + ' (' + b.total + ')')}">${esc(b.label)}<b>${b.total}</b></button>`).join('')}</div>`;
  const rows = pick.rows.map(r => {
    const tip = r.tip ? r.tip : r.t ? [r.t + (r.name ? ' · ' + r.name : ''), r.verdict ? r.verdict + ', score ' + r.value : 'score ' + r.value, r.sub, 'Click to open its chart. Ctrl+click for the full read.'].filter(Boolean).join('\n')
      : [r.name + ': mean score ' + r.value, r.sub, 'Click for every asset.'].join('\n');
    const attrs = r.t ? `data-chart="${esc(r.t)}" data-href="${esc(B.href + '?t=' + encodeURIComponent(r.t))}"` : r.chart ? `data-chart="${esc(r.chart)}" data-href="${esc(r.href || B.href)}" data-row="${esc(r.id || '')}"` : `data-href="${esc(B.href + '#fp-assets')}"`;
    return `<button class="sb tone-${esc(r.tone || 'none')}" ${attrs} title="${esc(tip)}"><i></i><span class="st">${esc(r.t || r.name)}</span>` +
      `<span class="sn">${esc(r.t ? r.name : '')}</span><span class="sv">${esc(r.value)}</span>${r.sub ? `<span class="ss">${esc(r.sub)}</span>` : ''}</button>`;
  }).join('');
  const flowHead = pick.id === 'bonds' || pick.id === 'world' ? `<div class="wsub quiet">Money in or out over a month (creations less redemptions)${pick.id === 'world' ? ', United States first' : ''}</div>` : '';
  const empty = rows ? '' : `<div class="wsub quiet">${pick.id === 'turned' ? 'No stock turned to buying or selling on the engine\'s last run.' : 'The engine left this list empty today.'}</div>`;
  const more = pick.total > pick.rows.length ? `<button class="sbmore" data-href="${esc(B.href)}" title="Open the full lists">${pick.total - pick.rows.length} more on the page</button>` : '';
  const head = B.breadth ? `<div class="wsub quiet" title="${esc('Engine day ' + B.asOf)}">${esc(B.breadth)}</div>` : '';
  const foot = `<div class="wfoot"><button data-wact="boards-refresh" title="Read the engine again">Refresh</button>${B.asOf ? `<em title="${esc('Made ' + (B.generatedAt ? new Date(B.generatedAt).toLocaleString() : ''))}">engine day ${esc(B.asOf)}</em>` : ''}</div>`;
  return sectionHtml('_boards', 'Smart money', 'flow', [], { keepEmpty: true, count: pick.total, top: head + tabs + flowHead + rows + empty + more + foot });
}
// Sectors: each SPDR sector fund against the S&P 500 over the span picked; click opens its chart.
const pts = (v) => (v > 0 ? '+' : v < 0 ? '−' : '±') + Math.abs(v).toFixed(1);
function sectorsSectionHtml() {
  const X = S.sectors;
  if (!X || !X.rows || !X.rows.length) return '';
  const span = (X.spans.find(p => p.id === S.prefs.sectorSpan) || X.spans.find(p => p.id === '21') || X.spans[0]);
  const tabs = `<div class="sbtabs">${X.spans.map(p => `<button class="sbt${p === span ? ' on' : ''}" data-sspan="${esc(p.id)}" title="${esc('Against the S&P 500 over ' + p.words)}">${esc(p.label)}</button>`).join('')}</div>`;
  const has = X.rows.filter(r => r.ex[span.id] != null).sort((a, b) => b.ex[span.id] - a.ex[span.id]);
  const list = has.concat(X.rows.filter(r => r.ex[span.id] == null));
  const top = Math.max(0.5, ...has.map(r => Math.abs(r.ex[span.id])));
  const rows = list.map(r => {
    const v = r.ex[span.id];
    const tone = v == null ? 'none' : v >= 0 ? 'good' : 'bad';
    const w = v == null ? 0 : Math.round(Math.abs(v) / top * 50);
    const inner = span.id === '21' && r.inner ? `${r.inner.t} ${pts(r.inner.ex)} pts vs ${r.t} this month` : '';
    const tip = [`${r.t} · ${r.name}`, v == null ? `No reading for ${span.words}.` : `${pts(v)} percentage points against SPY over ${span.words}`, inner, r.close != null ? `Last close ${r.close}` : '', 'Click to open its chart. Ctrl+click for the sector research page.'].filter(Boolean).join('\n');
    return `<button class="sb sx tone-${tone}" data-chart="${esc(r.t)}" data-href="${esc(X.href)}" title="${esc(tip)}"><i></i><span class="st">${esc(r.t)}</span><span class="sn">${esc(r.name)}</span>` +
      `<span class="sv">${v == null ? '' : esc(pts(v))}</span><span class="sxbar"><b class="${v != null && v < 0 ? 'neg' : 'pos'}" style="width:${w}%"></b></span></button>`;
  }).join('');
  const head = `<div class="wsub quiet">Against the S&amp;P 500, in percentage points</div>`;
  const foot = `<div class="wfoot"><button data-wact="sectors-refresh" title="Read the engine again">Refresh</button>${X.asOf ? `<em title="${esc('Closes through ' + X.asOf)}">closes to ${esc(X.asOf)}</em>` : ''}</div>`;
  return sectionHtml('_sectors', 'Sectors', 'heat', [], { keepEmpty: true, count: has.length, top: head + tabs + rows + foot });
}
// Sector money: money in or out of each fund (creations and redemptions), how many 13F managers hold it and whether
// its holders are accumulating or dumping. SPY first, then the sector funds, biggest money in first.
const signedUsd = (v) => (v == null ? '' : (v > 0 ? '+' : '') + usd(v));
const STANCE_TONE = { accumulating: 'good', dumping: 'bad', mixed: 'warn' };
function quarterName(iso) {
  const m = /^(\d{4})-(\d{2})/.exec(iso || '');
  return m ? `Q${Math.ceil(+m[2] / 3)} ${m[1]}` : '';
}
function sectorMoneySectionHtml() {
  const M = S.sectors && S.sectors.money;
  if (!M || !M.rows || !M.rows.length) return '';
  const span = M.spans.find(p => p.id === S.prefs.sectorMoneySpan) || M.spans.find(p => p.id === 'w20') || M.spans[0];
  const val = (r) => (span.kind === 'inst' ? (r.inst ? r.inst.net : null) : (r.flow ? r.flow[span.id] : null));
  const q = quarterName(M.instPeriod), qb = quarterName(M.instPrior);
  const tabs = `<div class="sbtabs">${M.spans.map(p => `<button class="sbt${p === span ? ' on' : ''}" data-smspan="${esc(p.id)}" title="${esc(p.kind === 'inst' ? `What 13F managers net bought or sold in ${q || 'the last quarter'}` : 'Money in or out of the fund over ' + p.words)}">${esc(p.label)}</button>`).join('')}</div>`;
  const bench = M.rows.filter(r => r.bench), rest = M.rows.filter(r => !r.bench);
  const has = rest.filter(r => val(r) != null).sort((a, b) => val(b) - val(a));
  const list = bench.concat(has, rest.filter(r => val(r) == null));
  const top = Math.max(1, ...list.map(r => Math.abs(val(r) || 0)));
  const rows = list.map(r => {
    const v = val(r);
    const tone = v == null ? 'none' : v >= 0 ? 'good' : 'bad';
    const w = v == null ? 0 : Math.round(Math.abs(v) / top * 50);
    const st = r.stance && r.stance.label;
    const holders = r.inst ? `${r.inst.h.toLocaleString()} 13F holders${r.inst.dh ? ` (${r.inst.dh > 0 ? '+' : '−'}${Math.abs(r.inst.dh)})` : ''}` : '';
    const sub = [holders, st].filter(Boolean).join(' · ');
    const f = r.flow, I = r.inst, F = r.funds;
    const tip = [
      `${r.t} · ${r.name}`,
      f ? `Money in or out (creations and redemptions, to ${M.flowsAsOf}): 1 week ${signedUsd(f.w5) || '–'}, 1 month ${signedUsd(f.w20) || '–'}${f.p20 != null ? ` (${pct1(f.p20, true)} of the fund)` : ''}, 3 months ${signedUsd(f.w60) || '–'}` : 'No money in or out figure.',
      I ? `13F managers, ${q} against ${qb}: ${I.h.toLocaleString()} hold it (${I.dh == null ? 'no earlier count' : (I.dh >= 0 ? '+' : '−') + Math.abs(I.dh)}), ${I.added || 0} new, ${I.closed || 0} sold out; net ${I.net != null && I.net < 0 ? 'sold' : 'bought'} ${usd(I.net == null ? null : Math.abs(I.net))}${I.netPct != null ? ` (${pct1(I.netPct, true)} of their stake)` : ''}` : 'No 13F holders figure.',
      F ? `Mutual funds (N-PORT reports to ${M.nportReport}): ${F.n} hold it (${F.dn == null ? 'no earlier count' : (F.dn >= 0 ? '+' : '−') + Math.abs(F.dn)}), net ${F.net != null && F.net < 0 ? 'sold' : 'bought'} ${usd(F.net == null ? null : Math.abs(F.net))}${F.netPct != null ? ` (${pct1(F.netPct, true)} of their stake)` : ''}` : '',
      st ? `Holders ${st}${r.stance.why.length ? ': ' + r.stance.why.join('; ') : ''}.` : '',
      r.smart ? `Smart money read on the fund: ${r.smart.verdict.toLowerCase()} (score ${r.smart.score}).` : '',
      'Click to open its chart.',
    ].filter(Boolean).join('\n');
    return `<button class="sb sx sm tone-${tone}" data-chart="${esc(r.t)}" title="${esc(tip)}"><i></i><span class="st">${esc(r.t)}</span><span class="sn">${esc(r.bench ? 'S&P 500' : r.name)}</span>` +
      `<span class="sv">${v == null ? '' : esc(signedUsd(v))}</span><span class="sxbar"><b class="${v != null && v < 0 ? 'neg' : 'pos'}" style="width:${w}%"></b></span>` +
      `<span class="ss">${sub ? esc(sub).replace(esc(st), `<em class="stc tone-${STANCE_TONE[st] || 'none'}">${esc(st)}</em>`) : ''}</span></button>`;
  }).join('');
  const what = span.kind === 'inst' ? `13F managers' net buying in ${q}, against ${qb}` : `Money in or out of each fund, ${span.words}`;
  const head = `<div class="wsub quiet">${esc(what)}</div>`;
  const dates = [M.flowsAsOf ? `flows to ${M.flowsAsOf}` : '', q ? `13F ${q}` : ''].filter(Boolean).join(' · ');
  const foot = `<div class="wfoot"><button data-wact="sectors-refresh" title="Read the engines again">Refresh</button>${dates ? `<em title="${esc('Mutual fund reports to ' + (M.nportReport || '?'))}">${esc(dates)}</em>` : ''}</div>`;
  return sectionHtml('_secmoney', 'Sector money', 'flow', [], { keepEmpty: true, count: list.length, top: head + tabs + rows + foot });
}
function workspacesSectionHtml() {
  const list = S.prefs.workspaces || [];
  const ask = S.wsAsk ? `<form class="wsask"><input id="ws-name" maxlength="40" placeholder="Name, e.g. Morning macro" autocomplete="off"><button type="submit">Save</button></form>` : '';
  const rows = list.map(w => `<div class="wsr" data-ws="${esc(w.name)}" role="button" tabindex="0" title="${esc(w.name)}: the chart and ${w.tabs} other tab${w.tabs === 1 ? '' : 's'}${w.saved ? '\nSaved ' + new Date(w.saved).toLocaleString() : ''}\nClick to open it. Your current tabs close.">` +
    `${JHIcon('layout4')}<span class="lb">${esc(w.name)}</span><span class="n">${w.tabs + 1}</span><button class="wsx" title="Delete this workspace">${X_ICON}</button></div>`).join('');
  const save = `<button class="wsave" data-wact="ws-save" title="Save the tabs open now under a name">+ Save the open tabs</button>`;
  return sectionHtml('_ws', 'Workspaces', 'layout2', [], { keepEmpty: true, open: S.wsAsk, count: list.length, top: rows + ask + (S.wsAsk ? '' : save) });
}

// The coloured buttons under Chart. Heatmaps, Watch and Favorites open their section and scroll to it;
// Desks, Pages and Engines open the full list of each (the same lists as "All chart desks" and so on).
const QUICK = [
  { q: 'heatmaps', label: 'Heatmaps', icon: 'heat', tip: 'Every heat map' },
  // Khalid 2026-12-17: "add an icon for all the strategies right below the heatmap icon for easy pulling".
  { q: 'strategies', label: 'Strategies', icon: 'strategy', tip: 'Every strategy: what to buy, when to sell, backtests and portfolios' },
  { q: '_watch', label: 'Watch', icon: 'gauge', tip: 'The Watch list' },
  { q: '_fav', label: 'Favorites', icon: 'star', tip: 'Your favourites' },
  // Khalid 2026-12-16 23:31 UTC: one button each for Economic calendar, News, Stock Scanner and Stock Analysis.
  { q: 'calendar', label: 'Economic calendar', icon: 'calendar', tip: 'Releases, central banks and earnings for the next two weeks' },
  { q: 'news', label: 'News', icon: 'news', tip: 'Market headlines' },
  { q: 'scanner', label: 'Stock scanner', icon: 'scan', tip: 'S&P 500 screens, smart money boards and every stock scanner' },
  { q: 'analysis', label: 'Stock analysis', icon: 'analysis', tip: 'The stock on the chart and every research page' },
  { q: 'desks', label: 'Desks', icon: 'desk', tip: 'All chart desks', lib: true },
  { q: 'pages', label: 'Pages', icon: 'page', tip: 'All pages', lib: true },
  { q: 'engines', label: 'Engines', icon: 'engine', tip: 'All engines', lib: true },
];
// Khalid, 2026-12-19 15:22 UTC: "Put an icon for each tools category below go and other icosn also i should be able to drag and
// change icons location". One icon per tools category (jh-tool-cats.js, shared with the site's side drawer) goes after the
// icons above, and every icon here, GO and Chart included, can be dragged to a new place. His order is kept in the app's
// settings (iconOrder) and swapped with the site's account copy through the site pages; "Default icon order" puts it back.
const TOOL_CATS = (typeof JHToolCats !== 'undefined' && JHToolCats.cats) || [];
TOOL_CATS.forEach(c => QUICK.push({ q: c.id, label: c.label, svg: c.icon, rgb: c.rgb, tip: c.tip, tool: true }));
// Khalid, 2026-12-21 16:59 UTC: "Put the icon for it below go" - a tools category marked top (the buy checklist) sits right under GO.
// Khalid, 2026-12-27 21:23 UTC: his AI icons right underneath Chart (marked under: "home"; the rule is firstOrder, shared with the site).
const ICON_DEFAULT = typeof JHToolCats !== 'undefined' ? JHToolCats.firstOrder(['go', 'home'].concat(QUICK.map(x => x.q))) : ['go', 'home'].concat(QUICK.map(x => x.q));
const DRAG_TIP = '\nDrag to move it (on a touch screen: press and hold, then drag).';
// Windows keeps drawing an icon's note over the page while the pointer rests there (his photo, 2026-12-28): it goes after three seconds.
let tipOf = null, tipAt = 0;
function tipBack() { clearTimeout(tipAt); if (tipOf && tipOf.dataset.tip) { tipOf.title = tipOf.dataset.tip; delete tipOf.dataset.tip; } tipOf = null; }
document.addEventListener('pointerover', (e) => { const b = e.target.closest && e.target.closest('.quick [title], .quick [data-tip]'); if (b === tipOf) return; tipBack(); if (!b) return; tipOf = b; tipAt = setTimeout(() => { b.dataset.tip = b.title; b.removeAttribute('title'); }, 3500); });
document.addEventListener('pointerleave', tipBack); window.addEventListener('blur', tipBack);
function qIcon(x) { return x.svg && typeof JHToolCats !== 'undefined' ? JHToolCats.svg(x.svg) : JHIcon(x.icon); }
function savedIconOrder() { const o = S.prefs && S.prefs.iconOrder; return o && Array.isArray(o.order) ? o.order : []; }
function iconOrder() { return typeof JHToolCats !== 'undefined' ? JHToolCats.order(ICON_DEFAULT, savedIconOrder()) : ICON_DEFAULT.slice(); }
function quickItemsHtml(ix) {
  const c = ix.counts || {};
  const n = { desks: c.desks || (ix.desks || []).length, pages: c.pages || (ix.pages || []).length, engines: c.engines || (ix.engines || []).length };
  const html = {
    // Khalid, 2026-12-15: "bloomberg go should be at the top page of my sidebar". Khalid 2026-12-16: "change the Bloomberg Go name to just GO".
    go: `<button class="home-item go-item q-drag" id="go-item" data-icon="go" title="${esc('GO · every engine by command' + DRAG_TIP)}"><b class="go-k">GO</b><span>Every engine by command</span></button>`,
    home: `<button class="home-item q-drag" id="home-item" data-icon="home" title="${esc((ix.home.title || 'Chart') + ' (Ctrl+H)' + DRAG_TIP)}">${JHIcon('chart')}<span>${esc(ix.home.title || 'Chart')}</span></button>`,
  };
  QUICK.forEach(x => {
    html[x.q] = `<button class="home-item q-item q-drag q-${esc(x.q.replace(/^_/, ''))}${x.tool ? ' q-tool' : ''}${x.q === S.qpanel ? ' on' : ''}" data-quick="${esc(x.q)}" data-icon="${esc(x.q)}"${x.lib ? ' data-qlib="1"' : ''}${x.rgb ? ` style="--qc:${esc(x.rgb)}"` : ''} title="${esc(x.tip + DRAG_TIP)}">${qIcon(x)}<span>${esc(x.label)}</span>${x.lib && n[x.q] ? `<span class="qn">${n[x.q]}</span>` : ''}</button>`;
  });
  const reset = savedIconOrder().length ? `<button class="q-reset" id="q-reset" title="Put every icon back in its first place">&#8634; Default icon order</button>` : '';
  // --qn: rows down to the last of Chart, his AI icons and his YouTube transcripts; in a low window the rows share the height (shell.css)
  const ids = iconOrder().filter(id => html[id]), qn = Math.max(...['home', 't-khalid', 't-assist', 't-model', 't-code', 't-yt'].map(id => ids.indexOf(id))) + 1;
  return `<div class="quick" id="quick-items" style="--qn:${qn || ids.length}">` + ids.map(id => html[id]).join('') + `</div>` + reset;
}
// The tools category panels: a line on how the tools were tested, then that category's pages and sections.
function qToolHtml(q) {
  const c = TOOL_CATS.find(k => k.id === q); if (!c) return '';
  const note = `<div class="wsub quiet qpad">${esc(c.note || '')}</div>`;
  // Khalid, 2026-12-21 22:02 UTC "Build all three": proven tools first, then the ones that cut risk, the plain pages, and the tools
  // that showed no edge in a reference group. Without today's verdicts the panel keeps its plain list; no page is ever left out.
  const V = typeof JHToolVerdicts !== 'undefined' ? JHToolVerdicts : null, g = V && V.groupCat(c);
  if (!g) return note + qLinks('_' + c.id + '-links', c.label, 'page', c.links.map(l => ['page', l[0], l[1]]));
  return note + g.map(k => qLinks('_' + c.id + '-' + k.key, k.title, k.key === 'proven' ? 'star' : 'page', k.items.map(i => { const w = V.word(i.x); return ['page', i.href, i.title + (w ? ' · ' + w : '')]; }))).join('');
}
// Khalid 2026-12-16 18:12: "they are only supposed to open that specific sections not the whole sidebar".
// Heatmaps, Watch and Favorites open a panel beside the left bar with only that section; the left bar stays as it is
// (folded or not) and the page moves over while the panel is open. Desks, Pages and Engines open the full list.
const QPANEL_W = 340;
function openQuick(q, lib, opts) {
  const place = (TOOL_CATS.find(k => k.id === q) || {}).open;   // an icon that is a place of its own (YouTube transcripts): one press opens it, no panel
  if (place) { closeQuick(); jh.open({ type: 'page', href: place }, opts || {}); return; }
  if (lib) { closeQuick(); jh.openPalette(q, ''); return; }
  S.qpanel = S.qpanel === q ? null : q;
  S.qpanelHtml = null;
  renderQuickPanel();
  ctagWatch();
}
function closeQuick() {
  if (!S.qpanel) return;
  S.qpanel = null; S.qpanelHtml = null;
  renderQuickPanel();
  ctagWatch(); ctagClose();
}
// Links under each of the four newer panels: the site's own pages and desks for that job, the S&P 500 and leaders first.
function qLinks(id, title, icon, list) {
  const items = list.map(x => x[0] === 'desk' ? (deskByKey(x[1]) ? { type: 'desk', key: x[1], title: x[2] } : null) : { type: 'page', href: x[1], title: x[2] }).filter(Boolean);
  return sectionHtml(id, title, icon, items, { open: true });
}
// Colour tags (Khalid 2026-12-21: "In Economic calendar i should be able to color tag anyone i want also i should be able
// to see all the tickers and data based on color tag ... a watchlist that have everything i tagged red").
// The tags are the site's (jh-color-tags.js): the app reads them from the chart page; a colour's list opens in the chart's
// watchlist with its live data. A tagged release also puts the series it charts into that colour's list.
const CTAG = [['red', '#f23645'], ['blue', '#2962ff'], ['green', '#089981'], ['orange', '#ff9800'], ['purple', '#9c27b0'], ['cyan', '#00bcd4'], ['pink', '#e91e63']];
const CTAG_HEX = Object.fromEntries(CTAG);
const CTAG_PERIOD = /\((?:(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*\.?(?:\s*[\/\-]?\s*\d{2,4})?|q[1-4](?:\s*\d{2,4})?|h[12]|\d{4})\)/gi;
function ctagEventKey(country, title) { return 'e:' + String(country || '').trim().toUpperCase() + '|' + String(title == null ? '' : title).replace(CTAG_PERIOD, ' ').toLowerCase().replace(/\s+/g, ' ').trim(); }
let ctagItems = [], ctagTimer = 0;
function ctagOf(it) {
  const T = S.ctags; if (!T) return '';
  return it.k === 'e' ? (T.events || {})[ctagEventKey(it.country, it.title)] || '' : (T.tickers || {})[it.sym] || '';
}
function ctagDot(it) {
  const i = ctagItems.push(it) - 1, c = ctagOf(it);
  return `<span class="ctg${c ? ' set' : ''}" data-ctag="${i}"${c ? ` style="background:${CTAG_HEX[c]}"` : ''} title="${c ? 'Tagged ' + c + '. Click to change or remove' : 'Colour tag'}"></span>`;
}
function ctagRefresh() {
  if (!jh.colorTags) return;
  jh.colorTags().then(t => { if (!t) return; if (JSON.stringify(t) === JSON.stringify(S.ctags)) return; S.ctags = t; if (S.qpanel === 'calendar') { S.qpanelHtml = null; renderQuickPanel(); } }).catch(() => {});
}
function ctagWatch() {
  clearInterval(ctagTimer); ctagTimer = 0;
  if (S.qpanel === 'calendar') { ctagRefresh(); ctagTimer = setInterval(ctagRefresh, 15000); }
}
function ctagListsHtml() {
  const T = S.ctags, n = (T && T.counts) || {};
  const chips = CTAG.map(([c, hex]) => { const k = n[c] || { total: 0, tickers: 0, events: 0 };
    return `<button class="ctl${k.total ? '' : ' zero'}" data-ctlist="${c}" title="${k.total ? `Open the ${c} watchlist in the chart: ${k.tickers} tickers with live data, ${k.events} releases tagged ${c}` : `Nothing tagged ${c} yet. Click a dot beside a release or a company`}"><i style="background:${hex}"></i>${c[0].toUpperCase() + c.slice(1)}<b>${k.total}</b></button>`; }).join('');
  const lists = T && Array.isArray(T.lists) ? T.lists.filter(l => (l.tickers || []).length || (l.events || []).length) : [];
  const body = lists.map(l => `<div class="ctrow"><i style="background:${CTAG_HEX[l.color] || '#888'}"></i><span>${esc([].concat((l.tickers || []).slice(0, 6), (l.events || []).slice(0, 4).map(e => e.title)).join(', ') + ((l.tickers || []).length + (l.events || []).length > 10 ? ' and more' : ''))}</span></div>`).join('');
  return sectionHtml('_qctag', 'Colour lists', 'star', [], { keepEmpty: true, open: true,
    top: `<div class="wsub quiet">${T ? 'Click a dot beside any release or company to tag it. Each colour opens as a watchlist in the chart, with live data.' : 'Colour tags load from the chart; open the chart once if they do not show.'}</div><div class="ctchips">${chips}</div>${body}` });
}
// Economic calendar: every country's high-impact releases and central bank decisions for two weeks, soonest first,
// then the week's earnings (S&P 500 first each day), then the calendar pages.
function qCalendarHtml() {
  const w = S.watch || {};
  ctagItems = [];
  const list = (w.calendarAll && w.calendarAll.length ? w.calendarAll : w.upcoming) || [];
  let day = '', rows = '';
  for (const e of list) {
    const d = e.date || (e.at != null ? new Date(e.at).toISOString().slice(0, 10) : '');
    if (d && d !== day) { day = d; rows += `<div class="qday">${esc(dayOnly(d))}</div>`; }
    const when = e.at != null ? clock(e.at, false) : 'time n/a';
    const cp = consPrev(e.subtitle);
    const soon = e.at != null && e.at - Date.now() < 3600000 && e.at > Date.now() - 1800000;
    const tip = [e.title, e.subtitle, e.at != null ? new Date(e.at).toLocaleString() : 'time not listed', e.chart ? `Click to chart ${e.chartWhat || e.chart}.` : 'Click for the economic calendar.'].filter(Boolean).join('\n');
    rows += `<button class="ev${soon ? ' soon' : ''}${cp ? ' two' : ''}" ${e.chart ? `data-chart="${esc(e.chart)}"` : 'data-href="/econ-calendar.html"'} title="${esc(tip)}">` +
      `${ctagDot({ k: 'e', country: e.country || '', title: e.title, sym: e.chart || '', what: e.chartWhat || '' })}<span class="et">${esc(when)}</span><span class="en">${esc(e.title)}${cp ? `<em>${esc(cp)}</em>` : ''}</span><span class="ec">${esc(e.country || '')}</span>${e.chart ? '<span class="ech" aria-hidden="true">↗</span>' : ''}</button>`;
  }
  const evEmpty = rows ? '' : '<div class="wsub quiet">The calendar is still loading.</div>';
  const cal = sectionHtml('_qcal', 'Releases and central banks', 'clock', [], { keepEmpty: true, open: true, count: list.length,
    top: `<div class="wsub quiet">High-impact releases and rate decisions for two weeks, your time. Click one to chart it.</div>` + rows + evEmpty });
  const ER = w.earnings || [];
  const TM = { BMO: 'before the open', AMC: 'after the close', DMH: 'during the day' };
  let eday = '', erows = '';
  for (const r of ER) {
    if (r.date !== eday) { eday = r.date; erows += `<div class="qday">${esc(dayOnly(r.date))}</div>`; }
    const tip = [r.t + (r.name ? ' · ' + r.name : ''), dayOnly(r.date) + (TM[r.time] ? ', ' + TM[r.time] : ''), r.eps != null ? 'Expected earnings per share ' + r.eps : '', r.capB != null ? '$' + r.capB + 'B market value' : '', r.sp500 ? 'In the S&P 500' : '', 'Click to open its chart.'].filter(Boolean).join('\n');
    erows += `<button class="sb qer${r.sp500 ? ' sp' : ''}" data-chart="${esc(r.t)}" title="${esc(tip)}">${ctagDot({ k: 't', sym: r.t })}<i></i><span class="st">${esc(r.t)}</span><span class="sn">${esc(r.name)}</span><span class="sv">${esc(TM[r.time] ? (r.time === 'BMO' ? 'open' : r.time === 'AMC' ? 'close' : 'day') : '')}</span></button>`;
  }
  const earn = erows ? sectionHtml('_qearn', 'Earnings this week', 'candles', [], { keepEmpty: true, open: true, count: ER.length,
    top: '<div class="wsub quiet">S&amp;P 500 companies first each day, then the largest. Click one for its chart.</div>' + erows + '<div class="wfoot"><button data-href="/earnings.html" class="evl">Earnings calls, listen live</button></div>' }) : '';
  const links = qLinks('_qcal-links', 'Calendar pages', 'calendar', [
    ['page', '/market-calendar.html', 'Week calendar: economy, earnings, dividends, listings, splits'],
    ['page', '/econ-calendar.html', 'Economic calendar'], ['page', '/economic-surprise.html', 'Economic surprise index'],
    ['page', '/catalyst-calendar.html', 'Catalyst calendar'], ['page', '/earnings.html', 'Earnings calls and the earnings desk'],
    ['page', '/earnings-season.html', 'S&P 500 earnings season'], ['page', '/corp-calendar.html', 'Dividends, splits and IPOs'],
    ['page', '/flow-dates.html?part=opex-calendar', 'Options expiry calendar'], ['desk', 'calendar', 'Calendar desk on the chart']]);
  return ctagListsHtml() + cal + earn + links;
}
// News: the stock on the chart first when it has headlines, then the market's newest headlines, then the news pages.
function qNewsHtml() {
  const b = S.brief, N = (S.watch && S.watch.news) || {};
  const row = (n) => `<button class="bn" data-url="${esc(n.url)}" title="${esc(n.title + '\n' + [n.source, n.date, (n.tickers || []).join(', ')].filter(Boolean).join(' · ') + '\nOpens in your browser.')}"><span class="bnt">${esc(n.title)}</span>` +
    `<span class="bns">${esc([(n.tickers || []).slice(0, 3).join(' '), n.source, newsAge(n.date)].filter(Boolean).join(' · '))}</span></button>`;
  const mine = b && b.symbol && (b.news || []).length ? sectionHtml('_qnews-sym', 'Headlines on ' + b.symbol, 'engine', [], { keepEmpty: true, open: true, count: b.news.length, top: b.news.map(row).join('') }) : '';
  const items = N.items || [];
  const mkt = sectionHtml('_qnews', 'Market headlines', 'news', [], { keepEmpty: true, open: true, count: items.length,
    top: (items.length ? items.map(row).join('') : '<div class="wsub quiet">Headlines are still loading.</div>') + (N.generated ? `<div class="wsub quiet">News engine read ${esc(ago(N.generated))}. Each headline opens in your browser.</div>` : '') });
  const links = qLinks('_qnews-links', 'News pages', 'page', [
    ['page', '/news-flow.html', 'News flow: the chart\'s stock, a watchlist or the market'],
    ['page', '/news-tape.html', 'News tape: busiest names today'], ['page', '/news-tape.html?part=news', 'News this morning'],
    ['page', '/analyst-actions.html', 'Analyst upgrades and downgrades'], ['page', '/finviz-signals.html?part=finviz', 'Finviz news and signals'],
    ['page', '/retail-flow.html?part=more', 'Retail flow and sentiment'], ['page', '/earnings.html', 'Earnings calls, listen live']]);
  return mine + mkt + links;
}
// Stock scanner: the S&P 500 screens from Watch, the smart money boards, then every scanner page and desk.
function qScannerHtml() {
  const spx = spxScreensHtml();
  const scr = spx ? `<div class="sec qsx" data-sec="_qscan-spx"><div class="sec-b">${spx}</div></div>` : '';
  const links = qLinks('_qscan-links', 'Scanners', 'search', [
    ['page', '/movers.html', 'Market movers: gainers, losers, unusual volume'], ['page', '/index-movers.html', 'Index movers: who moved the S&P 500'],
    ['desk', 'leaders', 'Leaders vs the S&P 500'], ['desk', 'strong', 'Strength vs the S&P 500'],
    ['page', '/momentum-map.html', 'Momentum map'], ['desk', 'volatility', 'Volatility and price spread'],
    ['desk', 'accum', 'Accumulation'], ['desk', 'dist', 'Distribution'], ['desk', 'reversal', 'Early reversals'], ['desk', 'bottom', 'Bottom desk'],
    ['page', '/finviz-signals.html', 'Finviz signals'], ['page', '/equity-confluence.html', 'Confluence radar'],
    ['page', '/fortress.html', 'Fortress coil: holds up in a dump'], ['page', '/options.html?part=options-scanner', 'Options scanner'],
    ['page', '/buybacks.html?part=buyback-scanner', 'Buyback filings']]);
  return scr + boardsSectionHtml() + links;
}
// Stock analysis: what the engines say about the stock on the chart, then research pages, opened on that stock where the page takes one.
function qAnalysisHtml() {
  const b = S.brief, sym = b && b.symbol && /^[A-Z][A-Z0-9.\-^=]{0,14}$/.test(b.symbol) ? b.symbol : '';
  const read = briefSectionHtml() || '<div class="wsub quiet qpad">Open a stock\'s chart and its read shows here.</div>';
  const on = sym ? ' on ' + sym : '';
  const quick = sym ? `<div class="wfoot qan-top"><button data-href="/why.html?ticker=${encodeURIComponent(sym)}" class="evl" title="Research desk on ${esc(sym)}">Research desk</button>` +
    `<button data-href="/compare.html?tickers=${encodeURIComponent(sym + ',SPY')}" class="evl" title="${esc(sym)} against the S&P 500">Against S&amp;P 500</button>` +
    `<button data-href="/symbol.html?s=${encodeURIComponent(sym)}" class="evl" title="Ticker page on ${esc(sym)}">Ticker page</button></div>` : '';
  const links = qLinks('_qan-links', 'Research' + on, 'analysis', [
    ['page', sym ? '/why.html?ticker=' + encodeURIComponent(sym) : '/why.html', 'Research desk' + on],
    ['page', sym ? '/symbol.html?s=' + encodeURIComponent(sym) : '/symbol.html', 'Ticker page' + on],
    ['page', sym ? '/compare.html?tickers=' + encodeURIComponent(sym + ',SPY') : '/compare.html', sym ? sym + ' against the S&P 500' : 'Compare tickers'],
    ['page', '/fundamentals-history.html', 'Fundamentals history'], ['page', '/valuations.html', 'Valuations: cheap vs expensive'],
    ['page', '/forensic.html', 'Financial statements'], ['desk', 'insiders', 'Insiders desk'],
    ['page', '/institutional-money.html?tab=insiders', 'Insider buys and sales'], ['page', '/squeeze.html?part=short-interest-research', 'Short interest'],
    ['page', '/analyst-actions.html', 'Analyst actions'], ['desk', 'eva', 'Economic value added'], ['desk', 'research', 'Research desk on the chart']]);
  return quick + read + links;
}
// Strategies: every strategy page in one list, picks first, then when to sell, backtests, portfolios and the specialist desks.
const STRATEGY_PAGES = [
  ['page', '/asset-picker.html', 'Asset picker: every asset ranked by return for the risk'],
  ['page', '/opportunity-finder.html', 'Opportunity finder: big upside, small downside'],
  ['page', '/market-cycle.html', 'Market cycle: every bull and bear market, its age and time left'],
  ['page', '/season.html', 'Season: when each stock and ETF tends to pump or dump'],
  ['page', '/where-to-hide.html', 'Where to hide: what falls least when the market breaks'],
  ['page', '/boom-signs.html', 'Booms and busts ahead: industries and stocks, from orders, metals and freight'],
  ['page', '/leading-indicators.html', 'Leading indicators: what turns before the economy, country by country'],
  ['page', '/fund-screener.html', 'Fund screener: every US fund by kind, return, risk, flows and yield'],
  ['page', '/indicator-screener.html', 'Indicator screener: any indicator with your own settings'],
  ['page', '/macro-maps.html', 'Macro maps: the world by inflation, rates, growth, jobs and yields, with a time slider'],
  ['page', '/compare-graphs.html', 'Compare graphs: prices, company numbers, economies and yield curves'],
  ['page', '/crisis-alarm.html', 'Crisis alarm: no buys, major warning, or red and all in cash'],
  ['page', '/qe-qt.html', 'QE and QT: what the Fed is doing and how near the next QE is'],
  ['page', '/money-markets.html', 'Money markets: what cash costs and who is short of it'],
  ['page', '/new-orders.html', 'New orders: US industries, 43 countries and your own list'],
  ['page', '/crypto-strategies.html', 'Crypto strategies: rules, picking coins and how much Bitcoin, tested'],
  ['page', '/whats-hot.html', 'What\'s hot: themes, ETFs and stocks, money in and out, most mentioned'],
  ['page', '/fallen-giants.html', 'Fallen giants: how far the biggest names fell, and their signals'],
  ['page', '/explosive.html', 'Most explosive: stocks and ETFs that pump big and dump big'],
  ['page', '/ways-in.html', 'Ways to invest: type anything, see every way in and the best one'],
  ['page', '/risk-reward.html', 'Risk versus reward meter'],
  ['page', '/sell.html', 'When to sell: 19 sell rules tested since 1996'],
  ['page', '/katlin.html', 'Katlin buy desk'], ['page', '/fortress.html', 'Fortress coil: holds up in a dump'],
  ['desk', 'bottom', 'Bottom desk'], ['page', '/trend-turns.html', 'Trend turns'],
  ['page', '/strategy-backtest.html', 'Strategy backtest: test a rule on any symbol'],
  ['page', '/live-scorecard.html?part=strategy-portfolio', 'Strategy portfolio: proven strategies combined'],
  ['page', '/live-scorecard.html?part=proven-portfolio', 'Proven-edge portfolio'],
  ['page', '/portfolio-builder.html', 'Portfolio builder: risk parity, risk budgets'],
  ['page', '/factor-model.html', 'Factor model: value, momentum, quality'],
  ['page', '/hf-crowding.html', 'Hedge fund crowding'],
  ['page', '/systematic-flows.html', 'Systematic flows: trend funds, vol control'],
  ['page', '/dealer-gamma.html', 'Dealer gamma: flip, call and put walls'],
  ['page', '/stat-arb.html', 'Pairs and baskets scanner'], ['page', '/stat-arb.html?part=pairs-arb', 'Pairs desk'],
  ['page', '/event-desk.html', 'Event-driven: mergers, index adds, spin-offs'],
  ['page', '/earnings.html?part=pead-signals', 'After-earnings drift signals'],
  ['page', '/carry-trade.html', 'Carry trade and unwind risk'],
  ['page', '/altseason.html?part=rotation-radar', 'Rotation radar'], ['page', '/market-extremes.html?part=top-signals', 'Top signals'],
  ['page', '/accuracy.html?part=signal-scorecard', 'Signal scorecard: how each signal did'],
  ['page', '/strategist.html', 'The strategist: whole-fleet read'],
];
function qStrategiesHtml() { return qLinks('_qstrat-links', 'Strategies', 'strategy', STRATEGY_PAGES); }
function quickPanelBody(q) {
  const ix = S.index;
  if (q === 'calendar') return qCalendarHtml();
  if (q === 'news') return qNewsHtml();
  if (q === 'scanner') return qScannerHtml();
  if (q === 'analysis') return qAnalysisHtml();
  if (q === 'strategies') return qStrategiesHtml();
  if (/^t-/.test(q)) return qToolHtml(q);
  if (q === 'heatmaps') {
    const heat = ix && ix.sections.find(s => s.id === 'heatmaps');
    return heat ? sectionHtml(heat.id, heat.title, heat.icon || 'heat', heat.items) : '';
  }
  if (q === '_watch') return watchSectionHtml();
  if (q === '_fav') return favSectionHtml();
  return '';
}
// These panels hold several sections, so their section titles show as headings (they do not fold).
const QMULTI = new Set(['calendar', 'news', 'scanner', 'analysis']);
function renderQuickPanel() {
  let p = document.getElementById('qpanel');
  document.querySelectorAll('#quick-items [data-quick]').forEach(b => b.classList.toggle('on', b.dataset.quick === S.qpanel));
  if (!S.qpanel) {
    if (p) p.remove();
    document.body.classList.remove('q-open');
    if (S.qpanelW) { S.qpanelW = 0; jh.setQuickPanel(0); }
    return;
  }
  const x = QUICK.find(k => k.q === S.qpanel);
  const empty = { _fav: 'No favourites yet. Click the star beside any page in the menu or the search box to add one.', _watch: 'Watch is still loading its first readings.', heatmaps: 'The heat maps list is still loading.', strategies: 'The strategies list is still loading.' };
  const body = quickPanelBody(S.qpanel) || `<div class="qp-empty">${esc(empty[S.qpanel] || '')}</div>`;
  const html = `<div class="qp-h q-${esc(S.qpanel.replace(/^_/, ''))}"${x.rgb ? ` style="--qc:${esc(x.rgb)}"` : ''}>${qIcon(x)}<span>${esc(x.label)}</span><button class="qp-x" data-qclose="1" title="Close (Esc)">${X_ICON}</button></div><div class="qp-b${QMULTI.has(S.qpanel) ? ' multi' : ''}">${body}</div>`;
  if (!p) {
    p = document.createElement('div');
    p.id = 'qpanel';
    document.body.appendChild(p);
  }
  if (html !== S.qpanelHtml) {
    const b = p.querySelector('.qp-b'), keep = b ? b.scrollTop : 0;
    p.innerHTML = html;
    S.qpanelHtml = html;
    const nb = p.querySelector('.qp-b'); if (nb && keep) nb.scrollTop = keep;
  }
  document.body.classList.add('q-open');
  if (S.qpanelW !== QPANEL_W) { S.qpanelW = QPANEL_W; jh.setQuickPanel(QPANEL_W); }
}

// Data pushes (watch, alerts, boards, This stock, markets, sectors, brief, menu index) can arrive several a second
// while the app starts or a chart changes; each full menu redraw is heavy, so they are folded into one redraw at most
// every 700 ms. Clicks and keys still redraw at once.
let sidebarTimer = null, sidebarLast = 0;
function sidebarSoon() {
  if (sidebarTimer) return;
  const wait = Math.max(0, 700 - (Date.now() - sidebarLast));
  sidebarTimer = setTimeout(() => { sidebarTimer = null; sidebarLast = Date.now(); renderSidebar(); }, wait);
}
// One menu part that fails on odd data must not freeze the whole menu on its last drawing: draw the rest and note it.
function menuPart(fn, name) {
  try { return fn() || ''; } catch (e) { console.error('menu part ' + name + ' failed', e); window.__jhMenuErr = name + ': ' + (e && e.message); return ''; }
}
function renderSidebar() {
  const ix = S.index;
  const el = $('#side-scroll');
  // an icon being dragged lives in this menu: draw again once it is dropped
  if (el && el.__jhDragActive && el.__jhDragActive()) { S.sidebarPending = true; return; }
  S.sidebarPending = false;
  if (!ix) { el.innerHTML = '<div style="padding:12px;color:var(--tx3)">Menu not loaded yet.</div>'; return; }
  // Khalid, 2026-12-15: "bloomberg go should be at the top page of my sidebar".
  // GO, Chart and the coloured icons are one block (quickItemsHtml), in his order. Khalid, 2026-12-16: "Under chart add icons
  // just like how you have GO and chart but in different colors: one for Heatmaps, one for Watch, one for favorites, ...".
  let h = menuPart(() => quickItemsHtml(ix), 'quickItemsHtml');
  // Khalid, 2026-12-14: "Put all the different heatmaps under the chart icon and above the watch icon".
  const heat = ix.sections.find(s => s.id === 'heatmaps');
  if (heat) h += sectionHtml(heat.id, heat.title, heat.icon || 'heat', heat.items);
  h += menuPart(() => watchSectionHtml(), 'watchSectionHtml');
  h += menuPart(() => alarmsSectionHtml(), 'alarmsSectionHtml');
  h += menuPart(() => leverageSectionHtml(), 'leverageSectionHtml');
  h += menuPart(() => alertsSectionHtml(), 'alertsSectionHtml');
  h += menuPart(() => briefSectionHtml(), 'briefSectionHtml');
  h += menuPart(() => boardsSectionHtml(), 'boardsSectionHtml');
  h += menuPart(() => sectorsSectionHtml(), 'sectorsSectionHtml');
  h += menuPart(() => sectorMoneySectionHtml(), 'sectorMoneySectionHtml');
  h += menuPart(() => favSectionHtml(), 'favSectionHtml');
  const rec = (S.prefs.recent || []).map(itemFromId).filter(Boolean).slice(0, 6);
  h += sectionHtml('_recent', 'Recent', 'clock', rec);
  h += menuPart(() => upcomingSectionHtml(), 'upcomingSectionHtml');
  h += menuPart(() => workspacesSectionHtml(), 'workspacesSectionHtml');
  for (const s of ix.sections) if (s !== heat) h += sectionHtml(s.id, s.title, s.icon || 'grid', s.items);
  const c = ix.counts || {};
  h += `<div class="lib">` +
    `<button class="it" data-lib="desks" title="Every chart desk">${JHIcon('desk')}<span class="lb">All chart desks</span><span class="n">${c.desks || ix.desks.length}</span></button>` +
    `<button class="it" data-lib="pages" title="Every page on justhodl.ai">${JHIcon('page')}<span class="lb">All pages</span><span class="n">${c.pages || ix.pages.length}</span></button>` +
    `<button class="it" data-lib="engines" title="Every engine">${JHIcon('engine')}<span class="lb">All engines</span><span class="n">${c.engines || ix.engines.length}</span></button>` +
    `</div>`;
  // Same menu as last time: leave the DOM alone, so a click in flight still lands. quickItemsHtml marks the open
  // panel's button itself: a menu rebuilt while a panel is open (new Watch readings) used to drop its highlight.
  if (S.qpanel) menuPart(() => { renderQuickPanel(); return ''; }, 'renderQuickPanel');
  if (h === S.sideHtml && el.childElementCount) { markActive(); return; }
  S.sideHtml = h;
  const keep = el.scrollTop;
  const typed = document.getElementById('ws-name');
  const typedVal = typed ? typed.value : '';
  const keepPa = ['pa-sym', 'pa-dir', 'pa-px'].map(i => { const x = document.getElementById(i); return x ? x.value : null; });
  const paFocus = document.activeElement && /^pa-/.test(document.activeElement.id || '') ? document.activeElement.id : '';
  // A data push that changes nothing on screen leaves the menu's buttons in place (redrawing them under the pointer
  // made clicks miss while several feeds were arriving).
  if (el.__jhHtml === h && el.firstElementChild) { markActive(); return; }
  el.innerHTML = h; el.__jhHtml = h;
  if (typedVal && document.getElementById('ws-name')) document.getElementById('ws-name').value = typedVal;
  ['pa-sym', 'pa-dir', 'pa-px'].forEach((i, k) => { const x = document.getElementById(i); if (x && keepPa[k] != null) x.value = keepPa[k]; });
  if (paFocus && document.getElementById(paFocus)) document.getElementById(paFocus).focus();
  el.scrollTop = keep;
  markActive();
  if (S.wsAsk) { const i = document.getElementById('ws-name'); if (i) i.focus(); }
  else if (S.paAsk && !paFocus) { const i = document.getElementById(S.paAsk.sym ? 'pa-px' : 'pa-sym'); if (i) i.focus(); }
}

function activeTab() { return S.tabs.tabs.find(t => t.id === S.tabs.active); }
function pathOf(u) { try { return new URL(u).pathname; } catch (e) { return ''; } }

function markActive() {
  const t = activeTab();
  const p = t && !t.pinned ? pathOf(t.url) : '';
  document.querySelectorAll('#side-scroll .it[data-id]').forEach(b => b.classList.toggle('on', !!p && b.dataset.id === 'page:' + p));
}

// A tab's price with thousands marks (49,581.37), so a long one reads at a glance.
function tabPx(v) {
  const a = Math.abs(v), d = a >= 1 ? 2 : a >= 0.01 ? 4 : 6;
  return v.toLocaleString('en-US', { minimumFractionDigits: d, maximumFractionDigits: d });
}
// The tab's live price and day change, coloured, with a ▲ or ▼ (TradingView's tab strip).
function tabQuoteHtml(q) {
  if (!q || q.px == null) return '';
  const px = tabPx(q.px);
  const ch = q.chgPct != null ? q.chgPct : q.chgPts;
  if (ch == null) return `<span class="tq"><span class="px">${esc(px)}</span></span>`;
  const cls = ch > 0 ? 'up' : ch < 0 ? 'dn' : '';
  const sg = ch > 0 ? '+' : ch < 0 ? '−' : '';
  const chTxt = q.chgPct != null ? `${sg}${Math.abs(q.chgPct).toFixed(2)}%` : `${sg}${Math.abs(q.chgPts).toFixed(2)} pt`;
  // The change comes first, so a narrow tab keeps it when the price no longer fits (2026-12-29).
  return `<span class="tq ${cls}"><span class="ar">${ch > 0 ? '▲' : ch < 0 ? '▼' : '•'}</span><span class="pc">${chTxt}</span><span class="px">${esc(px)}</span></span>`;
}
// What the tab's figure means, in its hover text.
function tabQuoteTip(t) {
  const q = t.q;
  if (!q || q.px == null) return '';
  const a = Math.abs(q.px), px = q.px.toFixed(a >= 1 ? 2 : a >= 0.01 ? 4 : 6);
  if (q.basis === 'obs') return `${t.symbol}: ${px}` + (q.chgPct != null ? `, ${q.chgPct > 0 ? '+' : ''}${q.chgPct}%` : q.chgPts != null ? `, ${q.chgPts > 0 ? '+' : ''}${q.chgPts} points` : '') + ` from the reading before${q.asOf ? ' (latest reading ' + q.asOf + ')' : ''}`;
  return `${t.symbol}: last ${px}` + (q.chgPct != null ? `, ${q.chgPct > 0 ? '+' : ''}${q.chgPct}% on the day` : '');
}
// Every chart tab has one shape (Khalid 2026-12-31: "this top tabs need better iux design and looks"): the ticker and its
// interval on top, the day's change and the price under it, in full; until the first price comes the second line waits.
// A page tab shows its name on one line at the same height.
function tabLabel(t) {
  if (t.symbol) {
    const l2 = t.q && t.q.px != null ? tabQuoteHtml(t.q) : '<span class="tq wait">…</span>';
    return `<span class="t t2"${t.q ? ` title="${esc(tabQuoteTip(t))}"` : ''}><span class="l1"><span class="sym">${esc(t.symbol)}</span>${t.tf ? `<span class="tf">${esc(t.tf)}</span>` : ''}</span><span class="l2">${l2}</span></span>`;
  }
  return `<span class="t"><span class="nm">${esc(t.pinned ? 'Chart' : (t.title || pathOf(t.url)))}</span></span>`;
}
// When the tabs no longer fit, the strip fades at the edge that hides more, and a button shows how many there are and lists
// them all (the mouse wheel and Ctrl+Tab still move along the strip).
function markTabOverflow() {
  const box = $('#tabs'), list = box && box.querySelector('.tablist');
  if (!list) return;
  const l = list.scrollLeft > 2, r = list.scrollLeft + list.clientWidth < list.scrollWidth - 2;
  box.classList.toggle('over-l', l); box.classList.toggle('over-r', r);
}
// 2026-12-11: the tabs sit in their own strip that scrolls sideways (mouse wheel too) once they no longer fit, like a browser.
// The + stays in view outside it, and the tab you are on is always scrolled into view.
function showActiveTab() {
  const list = document.querySelector('#tabs .tablist');
  const on = list && list.querySelector('.tab.on');
  if (!on) return;
  const a = on.offsetLeft - list.offsetLeft, b = a + on.offsetWidth;
  if (a < list.scrollLeft) list.scrollLeft = a;
  else if (b > list.scrollLeft + list.clientWidth) list.scrollLeft = b - list.clientWidth;
}
window.addEventListener('resize', () => { showActiveTab(); markTabOverflow(); });
function renderTabs() {
  const el = $('#tabs');
  const prev = el.querySelector('.tablist');
  const keep = prev ? prev.scrollLeft : 0;
  el.innerHTML = '<div class="tablist">' + S.tabs.tabs.map(t => {
    const lead = t.loading ? '<span class="spin"></span>' : JHIcon(t.pinned || t.symbol != null ? 'chart' : 'page');
    const tip = t.symbol ? `${t.symbol} chart${t.tf ? ' · ' + t.tf : ''}` : (t.title || '');
    return `<div class="tab ${t.id === S.tabs.active ? 'on' : ''} ${t.pinned ? 'pinned' : ''} ${t.failed || t.crashed ? 'failed' : ''} ${t.asleep ? 'resting' : ''}" data-tab="${esc(t.id)}" title="${esc(tip + (t.asleep ? '\nResting to save memory: opens again when you click it' : '') + '\n' + t.url)}" draggable="${t.pinned ? 'false' : 'true'}">` +
      `${lead}${tabLabel(t)}${t.pinned ? '' : `<button class="x" title="Close (Ctrl+W)">${X_ICON}</button>`}</div>`;
  }).join('') + `</div><button class="newtab tab-ctl" id="newtab" title="New chart tab (Ctrl+T)">${JHIcon('plus')}</button>` +
    `<button class="tabs-all tab-ctl" id="tabs-all" title="All open tabs">${S.tabs.tabs.length}<svg viewBox="0 0 24 24"><path d="M6 9l6 6 6-6"/></svg></button>`;
  const list = el.querySelector('.tablist');
  list.scrollLeft = keep;
  list.addEventListener('scroll', markTabOverflow, { passive: true });
  showActiveTab();
  markTabOverflow();
  const t = activeTab();
  // 2026-12-13 (Khalid): no page path in the bottom bar; only a zoom that isn't 100% shows there.
  $('#st-page').textContent = t && t.zoom && t.zoom !== 100 ? `zoom ${t.zoom}%` : '';
  markActive();
}

function ago(iso) {
  const ms = Date.now() - Date.parse(iso);
  if (!isFinite(ms)) return '';
  const m = Math.round(ms / 60000);
  if (m < 1) return 'just now';
  if (m < 60) return m + ' min ago';
  const h = Math.round(m / 60);
  if (h < 48) return h + ' h ago';
  return Math.round(h / 24) + ' days ago';
}

function renderStatus() {
  const ix = S.index;
  const cls = S.source === 'live' ? 'live' : 'old';
  const src = { live: 'live', saved: 'saved copy', 'built-in': 'built-in copy', none: 'none' }[S.source] || S.source;
  // 2026-12-13 (Khalid): the menu status text is gone from the bar; it lives in the version's hover text now.
  $('#st-version').textContent = 'v' + S.version;
  $('#st-version').title = ix ? `Menu ${src}, built ${ago(ix.generated_at)} (${ix.generated_at}${ix.commit ? ' · ' + ix.commit.slice(0, 7) : ''})` : 'Menu not loaded';
  renderPinned();
  const u = S.update || {};
  let uh = '';
  if (u.state === 'downloading') uh = `Downloading update ${u.percent ? Math.round(u.percent) + '%' : ''}`;
  // 2026-12-14: a downloaded update installs by itself once you step away; the button does it now.
  else if (u.state === 'ready') uh = `<span title="Installs by itself when you step away for 2 minutes, minimise the window or lock the screen. Your tabs and chart come back.">Update ${esc(u.next || '')} ready</span> <button id="restart-update">Restart now</button>`;
  else if (u.state === 'installing') uh = `Installing update ${esc(u.next || '')}…`;
  else if (u.state === 'error') uh = 'Update check failed';
  $('#st-update').innerHTML = uh;
}

function fmtNum(v) {
  const a = Math.abs(v);
  return v.toLocaleString([], { maximumFractionDigits: a >= 1000 ? 2 : a >= 10 ? 2 : 3, minimumFractionDigits: a >= 1000 ? 2 : 0 });
}
// The bottom bar ticker (Khalid, 2026-12-13): "add all the important metrics from watch and all the important macro
// metrics and it should keep moving slowly so that we fit a lot more there". The S&P 500 comes first, then the rates,
// the Fed and money markets, the dollar and fear and greed, every Watch reading, the alarm blocks, leverage and the
// return outlook, then the site's market tape (indexes, crypto, gold, oil, inflation and the rest). Flashing readings
// flash here too. It scrolls at an easy reading pace, stops under the pointer, and keeps its place when figures refresh.
// The S&P 500 and the US 10-year stay pinned at the left of the bottom bar (Khalid, 2026-12-13), outside the scroll.
function pinnedItems() {
  const M = S.markets || {}, out = [];
  const tone = (v) => (v == null ? '' : v > 0 ? 'up' : v < 0 ? 'dn' : '');
  if (M.spx) out.push({ label: 'S&P 500', value: M.spx.last.toLocaleString([], { maximumFractionDigits: 1, minimumFractionDigits: 1 }), chg: sgnTxt(M.spx.chg && M.spx.chg.d), tone: tone(M.spx.chg && M.spx.chg.d), chart: M.spx.chart, tip: 'S&P 500, change on the day' });
  if (M.us10y) out.push({ label: 'US 10Y', value: M.us10y.last.toFixed(2) + '%', chg: M.us10y.chg && M.us10y.chg.d != null ? sgnTxt(M.us10y.chg.d, 0, ' bp') : '', tone: tone(M.us10y.chg && M.us10y.chg.d), chart: M.us10y.chart, tip: 'US 10-year Treasury yield, change on the day in basis points' });
  return out;
}
function tpHtml(it) {
  if (it.head) return `<span class="tphd ${esc(it.head)}">${esc(it.label)}</span>`;
  const go = it.chart ? ` data-chart="${esc(it.chart)}"` : it.href ? ` data-href="${esc(it.href)}"` : '';
  const tw = it.toneWord ? ` tone-${esc(it.toneWord)}` : '';
  const tip = [it.tip, it.chart ? 'Click to chart ' + it.chart + ' in a new tab' : it.href ? 'Click to open its page' : ''].filter(Boolean).join('\n');
  return `<button class="tp${go ? ' go' : ''}${tw}${it.flash ? ' wflash wf' + it.flash + ' tpfl' : ''}"${go} title="${esc(tip)}"><span>${esc(it.label)}</span><b>${esc(String(it.value))}</b>${it.chg ? `<i class="${it.tone || ''}">${esc(it.chg)}</i>` : ''}</button>`;
}
/* The crisis alarm stands first in the bottom bar, in every tab, the chart's too; only the red level flashes (Khalid, 2027-01-02: "flash red crisis"). */
function renderCrisis() {
  const el = $('#st-crisis'), c = S.watch && S.watch.crisis;
  if (!el) return;
  const h = c ? `<button class="tp go cachip ca${c.level == null ? 'x' : c.level}" data-href="${esc(c.href)}" title="${esc(c.tip)}"><span>Crisis alarm</span><b>${esc(c.word)}</b></button>` : '';
  if (el.innerHTML !== h && S.crisisHtml !== h) { S.crisisHtml = h; el.innerHTML = h; }
}
function renderPinned() {
  renderCrisis();
  const el = $('#st-index');
  if (!el) return;
  const h = pinnedItems().map(tpHtml).join('');
  if (el.innerHTML !== h) el.innerHTML = h;
}
const sgnTxt = (v, d = 2, unit = '%') => (v == null ? '' : (v > 0 ? '+' : v < 0 ? '−' : '±') + Math.abs(v).toFixed(d) + unit);
function tickerItems() {
  const out = [], seen = new Set();
  const add = (it) => { if (!it || !it.label || it.value == null || it.value === '') return; const k = it.label.toLowerCase(); if (seen.has(k)) return; seen.add(k); out.push(it); };
  const tone = (v) => (v == null ? '' : v > 0 ? 'up' : v < 0 ? 'dn' : '');
  const M = S.markets || {};
  const R = M.rates || {};
  // S&P 500 and US 10Y are pinned at the left; the scroll opens with the day's top gainers and losers.
  if (M.spx) seen.add('s&p 500');
  if (M.us10y) seen.add('us 10y');
  const mv = S.movers;
  if (mv && (mv.up.length || mv.dn.length)) {
    const one = (r) => add({ label: r.t, value: r.px.toFixed(2), chg: sgnTxt(r.chgPct), tone: r.chgPct > 0 ? 'up' : 'dn', chart: r.t, tip: `${r.n || r.t}: ${sgnTxt(r.chgPct)} on the day${mv.from === 'daily' ? ' (last two daily closes: the live quote source is not answering)' : ''}. Among the ${mv.of} largest US stocks, read ${new Date(mv.at).toLocaleTimeString([], { hour: 'numeric', minute: '2-digit' })}.` });
    if (mv.up.length) { out.push({ head: 'up', label: 'Top gainers today' }); mv.up.forEach(one); }
    if (mv.dn.length) { out.push({ head: 'dn', label: 'Top losers today' }); mv.dn.forEach(one); }
  }
  if (M.spx) add({ label: 'S&P 500', value: M.spx.last.toLocaleString([], { maximumFractionDigits: 1, minimumFractionDigits: 1 }), chg: sgnTxt(M.spx.chg && M.spx.chg.d), tone: tone(M.spx.chg && M.spx.chg.d), chart: M.spx.chart, tip: 'S&P 500, change on the day' });
  const rate = (label, x) => { if (x) add({ label, value: x.last.toFixed(2) + '%', chg: x.chg && x.chg.d != null ? sgnTxt(x.chg.d, 0, ' bp') : '', tone: tone(x.chg && x.chg.d), chart: x.chart, tip: label + ', change on the day in basis points' }); };
  rate('US 1M', R.us1m); rate('4W bill', R.us4w); rate('US 2Y', R.us2y);
  const y = M.spxYield;
  if (y) add({ label: 'S&P yield', value: y.last.toFixed(2) + '%', chg: y.flash ? 'Treasuries at or above it' : '', flash: y.flash ? 3 : 0, chart: y.chart, tip: 'S&P 500 earnings yield (100 / P/E). It flashes when a Treasury yield reaches it.' });
  rate('US 10Y', M.us10y); rate('US 30Y', R.us30y); rate('Junk yield', R.hy);
  const f = M.fedBalance;
  if (f) add({ label: 'Fed balance sheet', value: '$' + (f.last / 1000).toFixed(2) + 'T', chg: sgnTxt(f.yoyPct, 1) + ' yr', tone: tone(f.yoyPct), chart: f.chart, tip: `Fed balance sheet, ${sgnTxt(f.yoyB, 0, '')} billion from a year ago; ${f.pace}` });
  const fl = M.fedLending;
  if (fl) add({ label: 'Fed borrowing', value: '$' + fl.last.toFixed(1) + 'B', chg: fl.flash ? fl.band : fl.mult.toFixed(1) + 'x 13w', flash: fl.flash || 0, tone: tone(fl.rise), chart: fl.chart, tip: "Banks' borrowing from the Fed: " + fl.why });
  const so = M.sofr;
  if (so) add({ label: 'SOFR', value: so.last.toFixed(2) + '%', chg: so.flash ? 'Spike' : (so.dayBp ? sgnTxt(so.dayBp, 0, ' bp') : ''), flash: so.flash || 0, tone: tone(so.dayBp), chart: so.chart, tip: so.why || 'SOFR overnight' });
  if (M.dxy) add({ label: 'Dollar index', value: M.dxy.last.toFixed(2), chg: sgnTxt(M.dxy.chg && M.dxy.chg.d), tone: tone(M.dxy.chg && M.dxy.chg.d), chart: M.dxy.chart, tip: 'Dollar index, change on the day' });
  if (M.fg) add({ label: 'Fear & greed', value: String(Math.round(M.fg.value)), chg: M.fg.label || '', tip: 'Fear and greed gauge built in the app from five market inputs' });
  const W = S.watch || {};
  (W.readings || []).forEach(r => add({ label: r.title, value: r.value, flash: r.flash ? Math.min(4, r.flash | 0) : 0, toneWord: r.tone, href: r.href, tip: r.tip || r.title }));
  const al = W.alarms;
  if (al && al.blocks) al.blocks.forEach(b => add({ label: b.title + ' alarm', value: b.band, flash: b.level || 0, href: b.href, tip: (b.why || [])[0] || b.title }));
  const lv = W.leverage;
  if (lv) {
    const m = lv.margin;
    if (m) add({ label: 'Margin debt', value: '$' + (m.debtB == null ? '?' : m.debtB.toFixed(0)) + 'B', chg: sgnTxt(m.yoyPct, 1) + ' yr', tone: tone(m.yoyPct), flash: m.level || 0, href: m.href, tip: (m.why || []).join(' ') || 'FINRA margin debt' });
    const fl = (sd) => (sd.flows.find(x => x.k === 'm1') || {});
    const pf = (sd) => (sd.perf.find(x => x.k === 'm1') || {});
    [lv.bull, lv.bear].forEach(sd => add({ label: sd.key === 'bull' ? '3x bull money 1M' : '3x inverse money 1M', value: fl(sd).text || '–', chg: pf(sd).v == null ? '' : 'returned ' + pf(sd).text, tone: tone(pf(sd).v), href: lv.href, tip: sd.name + ': money in or out over a month and the month\'s return' }));
  }
  const spx = W.spx;
  if (spx && spx.lists) {
    // the day's biggest S&P 500 faller, and how many large members sit at their highs, lows, near a ceiling, on a floor
    const L = (id) => spx.lists.find(l => l.id === id);
    const d = L('dump_d1');
    if (d && d.rows[0]) add({ label: 'Biggest S&P faller', value: d.rows[0].t + ' ' + d.rows[0].value, chg: '', toneWord: 'bad', chart: d.rows[0].t, tip: (d.rows[0].name || d.rows[0].t) + ': the largest fall today among the 200 largest S&P 500 members' });
    [['highs', 'S&P at highs', 'good'], ['lows', 'S&P at lows', 'bad'], ['ceiling', 'Near a ceiling', 'warn'], ['floor', 'With a floor', 'good'], ['dbl_bottom', 'Double bottoms', 'good'], ['dbl_top', 'Double tops', 'bad']].forEach(([id, label, tn]) => {
      const l = L(id);
      if (l) add({ label, value: String(l.total), chg: l.rows[0] ? 'first ' + l.rows[0].t : '', toneWord: l.total ? tn : '', tip: l.title + ': ' + l.why });
    });
  }
  (S.tape && S.tape.items || []).forEach(it => {
    const lab = String(it.label || '');
    if (/^(spx|s&p 500|sp500)$/i.test(lab) && seen.has('s&p 500')) return;
    if (/^us10y$/i.test(lab) && seen.has('us 10y')) return;
    add({ label: lab, value: it.display || fmtNum(it.value), chg: it.chg == null ? '' : sgnTxt(it.chg), tone: tone(it.chg), chart: it.chart,
      tip: [it.definition || it.label, it.source ? 'Source: ' + it.source : '', it.observed ? 'As of ' + new Date(it.observed).toLocaleString() : ''].filter(Boolean).join('\n') });
  });
  return out;
}
const TICKER_PX_PER_S = 34;
function renderTape() {
  const el = $('#st-tape');
  const items = tickerItems();
  if (!items.length) { el.innerHTML = ''; S.tickerHtml = ''; renderPinned(); return; }
  renderPinned();
  const one = items.map(tpHtml).join('<span class="tpsep">·</span>');
  if (one === S.tickerHtml) return;
  S.tickerHtml = one;
  let frac = 0;
  if (S.tickerAnim && S.tickerAnim.effect) {
    const d = S.tickerAnim.effect.getTiming().duration;
    frac = d ? ((S.tickerAnim.currentTime || 0) % d) / d : 0;
    S.tickerAnim.cancel();
  }
  el.innerHTML = `<div class="tkr"><div class="tkrow">${one}<span class="tpsep">·</span></div><div class="tkrow" aria-hidden="true">${one}<span class="tpsep">·</span></div></div>`;
  el.dataset.items = String(items.length);
  const track = el.firstElementChild, row = track.firstElementChild;
  const w = row.getBoundingClientRect().width;
  const still = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  if (!w || still || !track.animate) { S.tickerAnim = null; return; }
  const duration = Math.max(20000, (w / TICKER_PX_PER_S) * 1000);
  S.tickerAnim = track.animate([{ transform: 'translateX(0)' }, { transform: `translateX(-${w}px)` }], { duration, iterations: Infinity });
  S.tickerAnim.currentTime = frac * duration;
  if (S.tickerPaused) S.tickerAnim.pause();
}
document.addEventListener('mouseover', (e) => { if (e.target.closest && e.target.closest('#st-tape') && S.tickerAnim && !S.tickerPaused) { S.tickerPaused = true; S.tickerAnim.pause(); } });
document.addEventListener('mouseout', (e) => {
  if (!e.target.closest || !e.target.closest('#st-tape')) return;
  if (e.relatedTarget && e.relatedTarget.closest && e.relatedTarget.closest('#st-tape')) return;
  S.tickerPaused = false; if (S.tickerAnim) S.tickerAnim.play();
});

function applyPrefs() {
  document.body.classList.toggle('side-collapsed', !!S.prefs.sidebarCollapsed);
}

// ---------- colour tag picker ----------
function ctagClose() { const p = document.getElementById('ctag-pick'); if (p) p.remove(); }
function ctagPick(dot, it) {
  ctagClose();
  const cur = ctagOf(it), p = document.createElement('div');
  p.id = 'ctag-pick';
  p.innerHTML = `<div class="cth">${esc('Colour tag: ' + (it.k === 'e' ? [it.country, it.title].filter(Boolean).join(' ') : it.sym))}${it.k === 'e' && it.sym ? `<em>${esc((it.what || it.sym) + ' joins that colour\'s watchlist')}</em>` : ''}</div><div class="ctr">` +
    CTAG.map(([c, hex]) => `<button data-ctc="${c}" class="${cur === c ? 'on' : ''}" style="background:${hex}" title="${c[0].toUpperCase() + c.slice(1)}"></button>`).join('') +
    (cur ? '<button data-ctc="" class="x">Remove tag</button>' : '') + '</div>';
  document.body.appendChild(p);
  const r = dot.getBoundingClientRect(), pw = p.offsetWidth, ph = p.offsetHeight;
  p.style.left = Math.max(6, Math.min(r.left - 6, window.innerWidth - pw - 6)) + 'px';
  p.style.top = (r.bottom + ph + 6 > window.innerHeight ? Math.max(6, r.top - ph - 6) : r.bottom + 6) + 'px';
  p.addEventListener('click', (ev) => {
    const b = ev.target.closest('[data-ctc]'); if (!b) return;
    ev.stopPropagation(); ctagClose();
    const c = b.dataset.ctc;
    // show the new colour at once; the chart page's answer replaces it
    S.ctags = S.ctags || { events: {}, tickers: {}, counts: {}, lists: [] };
    if (it.k === 'e') { const k = ctagEventKey(it.country, it.title); if (c) S.ctags.events[k] = c; else delete S.ctags.events[k]; }
    if (it.sym && (it.k === 't' || c || (S.ctags.tickers || {})[it.sym] === cur)) { if (c) S.ctags.tickers[it.sym] = c; else delete S.ctags.tickers[it.sym]; }
    S.qpanelHtml = null; renderQuickPanel();
    jh.setColorTag(it, c).then(t => { if (t) { S.ctags = t; S.qpanelHtml = null; renderQuickPanel(); } else ctagRefresh(); }).catch(ctagRefresh);
  });
}
document.addEventListener('click', (e) => {
  const t = e.target; if (!t.closest) return;
  if (!t.closest('#ctag-pick')) { if (document.getElementById('ctag-pick') && !t.closest('[data-ctag]')) ctagClose(); }
  const dot = t.closest('#qpanel [data-ctag]');
  if (dot) { e.preventDefault(); e.stopImmediatePropagation(); const it = ctagItems[+dot.dataset.ctag]; if (it) ctagPick(dot, it); return; }
  const cl = t.closest('#qpanel [data-ctlist]');
  if (cl) { e.preventDefault(); e.stopImmediatePropagation(); jh.openColorList(cl.dataset.ctlist); }
}, true);
document.addEventListener('keydown', (e) => { if (e.key === 'Escape') ctagClose(); }, true);

// ---------- events ----------
// Opening a page or map from the panel closes the panel, so the page gets the room back.
document.addEventListener('click', (e) => {
  const t = e.target;
  if (!S.qpanel || !t.closest || !t.closest('#qpanel')) return;
  if (t.closest('.acts') || t.closest('#fav-picker')) return;
  if (t.closest('.it[data-id]') || t.closest('[data-href]')) setTimeout(closeQuick, 0);
}, true);
document.addEventListener('click', (e) => {
  const tgt = e.target;
  const tab = tgt.closest('.tab');
  if (tab) {
    if (tgt.closest('.x')) { jh.closeTab(tab.dataset.tab); return; }
    jh.activateTab(tab.dataset.tab); return;
  }
  const tp = tgt.closest('.tp[data-chart]');
  if (tp) { if (e.ctrlKey || e.metaKey) jh.showChart(tp.dataset.chart); else jh.newChart(tp.dataset.chart); return; }
  const wa = tgt.closest('[data-wact]');
  if (wa) {
    const a = wa.dataset.wact;
    if (a === 'alerts') jh.alertsMenu();
    else if (a === 'refresh') { jh.refreshWatch(); jh.refreshMarkets(); }
    else if (a === 'ws-save') { S.wsAsk = true; renderSidebar(); }
    else if (a === 'pa-new') jh.askAlert();
    else if (a === 'brief-alert') jh.askAlert(S.brief && S.brief.symbol);
    else if (a === 'pa-clear') jh.clearAlerts();
    else if (a === 'pa-check') jh.checkAlerts();
    else if (a === 'brief-refresh') jh.refreshBrief();
    else if (a === 'boards-refresh') jh.refreshBoards();
    else if (a === 'sectors-refresh') jh.refreshSectors();
    return;
  }
  const pa = tgt.closest('.pa[data-pa]');
  if (pa) { if (tgt.closest('.pax')) jh.removeAlert(pa.dataset.pa); else jh.newChart(pa.dataset.sym); return; }
  if (tgt.closest('.paask')) return;
  const wsr = tgt.closest('.wsr');
  if (wsr) { if (tgt.closest('.wsx')) jh.removeWorkspace(wsr.dataset.ws); else jh.openWorkspace(wsr.dataset.ws); return; }
  const sxt = tgt.closest('.sbt[data-sxtab]');
  const mmt = tgt.closest('.sbt[data-mmtab]');
  if (mmt) { S.momTab = mmt.dataset.mmtab; try { localStorage.setItem('jh-mom-tab', S.momTab); } catch (err) { /* private storage */ } renderSidebar(); return; }
  if (sxt) { S.spxTab = sxt.dataset.sxtab; try { localStorage.setItem('jh-spx-tab', S.spxTab); } catch (err) { /* private storage */ } renderSidebar(); return; }
  const sbt = tgt.closest('.sbt[data-sboard]');
  if (sbt) { S.prefs.smBoard = sbt.dataset.sboard; jh.setBoard(sbt.dataset.sboard); renderSidebar(); return; }
  const mkh = tgt.closest('.mkh[data-chart], .srb[data-chart], .srp[data-chart], .ev[data-chart], .wr[data-chart]');
  if (mkh) { jh.newChart(mkh.dataset.chart); return; }
  const srb = tgt.closest('.srb[data-href]');
  if (srb) { jh.open({ type: 'page', href: srb.dataset.href }, { newTab: e.ctrlKey || e.metaKey || e.shiftKey }); return; }
  const bn = tgt.closest('.bn[data-url]');
  if (bn) { jh.open({ type: 'url', url: bn.dataset.url }); return; }
  const ssp = tgt.closest('.sbt[data-sspan]');
  if (ssp) { S.prefs.sectorSpan = ssp.dataset.sspan; jh.setSectorSpan(ssp.dataset.sspan); renderSidebar(); return; }
  const smsp = tgt.closest('.sbt[data-smspan]');
  if (smsp) { S.prefs.sectorMoneySpan = smsp.dataset.smspan; jh.setSectorMoneySpan(smsp.dataset.smspan); renderSidebar(); return; }
  const sb = tgt.closest('.sb[data-chart]');
  if (sb && !(e.ctrlKey || e.metaKey)) { jh.newChart(sb.dataset.chart); return; }
  const bc = tgt.closest('.wr.br[data-chart]');
  if (bc && !(e.ctrlKey || e.metaKey)) { jh.newChart(bc.dataset.chart); return; }
  const wh = tgt.closest('.al[data-href], .tp[data-href], .lvm[data-href], .lvs[data-href], .cr[data-href], .wr[data-href], .wb[data-href], .ro[data-href], .wc[data-href], .ev[data-href], .evl[data-href], .sb[data-href], .sbmore[data-href]');
  if (wh) { jh.open({ type: 'page', href: wh.dataset.href }, { newTab: e.ctrlKey || e.metaKey || e.shiftKey }); return; }
  if (tgt.closest('.wsask')) return;
  const fp = tgt.closest('#fav-picker');
  if (fp) {
    const c = tgt.closest('[data-fcolor]');
    if (c) { jh.setFavoriteColor(fp.dataset.for, c.dataset.fcolor); closePicker(); }
    else if (tgt.closest('[data-fremove]')) { jh.removeFavorite(fp.dataset.for); closePicker(); }
    return;
  }
  closePicker();
  const fc = tgt.closest('[data-ffilter]');
  if (fc) { const v = fc.dataset.ffilter; jh.setFavoriteFilter((S.prefs.favFilter || '') === v ? '' : v); return; }
  const it = tgt.closest('.it');
  if (it && it.dataset.lib) { jh.openPalette(it.dataset.lib, ''); return; }
  if (it && it.dataset.id) {
    const item = itemFromId(it.dataset.id);
    if (!item) return;
    if (tgt.closest('.a-fav')) { openPicker(it); return; }
    if (tgt.closest('.a-up')) { jh.moveFavorite(it.dataset.id, -1); return; }
    if (tgt.closest('.a-down')) { jh.moveFavorite(it.dataset.id, 1); return; }
    const newTab = !!tgt.closest('.a-tab') || e.ctrlKey || e.metaKey || e.shiftKey;
    jh.open(item, { newTab }); return;
  }
  const sh = tgt.closest('.sec-h');
  if (sh) {
    const sec = sh.parentElement;
    if (document.body.classList.contains('side-collapsed')) { jh.setSidebar(false); if (sec.classList.contains('closed')) { sec.classList.remove('closed'); jh.setSection(sec.dataset.sec, false); } return; }
    const closed = sec.classList.toggle('closed');
    jh.setSection(sec.dataset.sec, closed);
    return;
  }
  if (tgt.closest('#newtab')) { jh.newChart(); return; }
  if (tgt.closest('#tabs-all')) { if (jh.tabList) jh.tabList(); return; }
  const lay = tgt.closest('[data-layout]');
  if (lay) { jh.chartLayout(Number(lay.dataset.layout)); return; }
  if (tgt.closest('#chart-menu')) { jh.chartMenu(); return; }
  if (tgt.closest('#q-reset')) { S.prefs.iconOrder = { order: [], ts: Date.now() }; jh.setIconOrder(S.prefs.iconOrder); renderSidebar(); return; }
  if (tgt.closest('#go-item')) { jh.open({ type: 'desk', key: 'go' }, { newTab: e.ctrlKey || e.metaKey || e.shiftKey }); return; }
  if (tgt.closest('#home-item')) { jh.home(); return; }
  const qb = tgt.closest('[data-quick]');
  if (qb) { openQuick(qb.dataset.quick, !!qb.dataset.qlib, { newTab: e.ctrlKey || e.metaKey || e.shiftKey }); return; }
  if (tgt.closest('[data-qclose]')) { closeQuick(); return; }
  if (tgt.closest('#search-btn')) { jh.openPalette('all', ''); return; }
  if (tgt.closest('#menu-btn')) { jh.appMenu(); return; }
  if (tgt.closest('#collapse-btn')) { jh.setSidebar(!S.prefs.sidebarCollapsed); return; }
  if (tgt.closest('#restart-update')) { jh.installUpdate(); return; }
});
document.addEventListener('auxclick', (e) => {
  if (e.button !== 1) return;
  const tab = e.target.closest('.tab');
  if (tab) { jh.closeTab(tab.dataset.tab); return; }
  const it = e.target.closest('.it[data-id]');
  if (it) { const item = itemFromId(it.dataset.id); if (item) jh.open(item, { newTab: true }); }
});
document.addEventListener('contextmenu', (e) => {
  const tab = e.target.closest('.tab');
  if (tab) { e.preventDefault(); jh.tabMenu(tab.dataset.tab); return; }
  const it = e.target.closest('.it[data-id]');
  if (it) { e.preventDefault(); openPicker(it); }
});
document.addEventListener('keydown', (e) => {
  if (e.key === 'Escape') { closePicker(); if (!document.getElementById('fav-picker')) closeQuick(); if (S.wsAsk || S.paAsk) { S.wsAsk = false; S.paAsk = null; renderSidebar(); } }
});
document.addEventListener('submit', (e) => {
  if (e.target.closest('.paask')) {
    e.preventDefault();
    const sym = ($('#pa-sym').value || '').trim().toUpperCase(), price = parseFloat(String($('#pa-px').value || '').replace(/[, ]/g, ''));
    if (!sym || !(price > 0)) { const bad = !sym ? $('#pa-sym') : $('#pa-px'); bad.classList.add('bad'); bad.focus(); return; }
    jh.addAlert({ sym, price, dir: $('#pa-dir').value });
    S.paAsk = null; renderSidebar();
    return;
  }
  if (!e.target.closest('.wsask')) return;
  e.preventDefault();
  const v = ($('#ws-name').value || '').trim();
  S.wsAsk = false;
  if (v) jh.saveWorkspace(v); else renderSidebar();
});
// drag tabs to reorder
let dragId = null;
document.addEventListener('wheel', (e) => {
  const list = e.target.closest && e.target.closest('#tabs .tablist');
  if (!list || list.scrollWidth <= list.clientWidth) return;
  list.scrollLeft += Math.abs(e.deltaY) > Math.abs(e.deltaX) ? e.deltaY : e.deltaX;
  e.preventDefault();
}, { passive: false });
// drag favourites up and down (inside one colour, so red always stays on top)
let favDrag = null;
function favDropTarget(e) {
  const t = e.target.closest && e.target.closest('.sec[data-sec="_fav"] .it[data-fav]');
  if (!favDrag || !t || t.dataset.id === favDrag.id || t.dataset.fav !== favDrag.col) return null;
  const r = t.getBoundingClientRect();
  return { el: t, after: e.clientY > r.top + r.height / 2 };
}
function clearDropMarks() { document.querySelectorAll('.drop-before,.drop-after,.dragging').forEach(x => x.classList.remove('drop-before', 'drop-after', 'dragging')); }
document.addEventListener('dragstart', (e) => {
  const f = e.target.closest && e.target.closest('.sec[data-sec="_fav"] .it[data-fav]');
  if (f) { closePicker(); favDrag = { id: f.dataset.id, col: f.dataset.fav }; f.classList.add('dragging'); e.dataTransfer.effectAllowed = 'move'; e.dataTransfer.setData('text/plain', f.dataset.id); return; }
  const t = e.target.closest && e.target.closest('.tab'); if (t) { dragId = t.dataset.tab; e.dataTransfer.effectAllowed = 'move'; }
});
document.addEventListener('dragend', () => { favDrag = null; clearDropMarks(); });
document.addEventListener('dragover', (e) => {
  if (favDrag) {
    const d = favDropTarget(e);
    document.querySelectorAll('.drop-before,.drop-after').forEach(x => x.classList.remove('drop-before', 'drop-after'));
    if (d) { e.preventDefault(); d.el.classList.add(d.after ? 'drop-after' : 'drop-before'); }
    return;
  }
  if (dragId && e.target.closest('.tab')) e.preventDefault();
});
document.addEventListener('drop', (e) => {
  if (favDrag) {
    const d = favDropTarget(e);
    if (d) { e.preventDefault(); jh.moveFavorite(favDrag.id, { target: d.el.dataset.id, after: d.after }); }
    favDrag = null; clearDropMarks();
    return;
  }
  const t = e.target.closest('.tab');
  if (!dragId || !t) return;
  e.preventDefault();
  const to = S.tabs.tabs.findIndex(x => x.id === t.dataset.tab);
  jh.moveTab(dragId, to);
  dragId = null;
});
setInterval(() => { renderStatus(); if ((S.watch || S.alerts) && !document.querySelector('.paask, .wsask')) renderSidebar(); }, 60000);

(async function boot() {
  const s = await jh.init();
  if (!s) return;
  Object.assign(S, { index: s.index, source: s.indexSource, tabs: s.tabs, prefs: s.prefs, update: s.update, version: s.version, site: s.site, watch: s.watch, tape: s.tape, alerts: s.alerts, brief: s.brief, boards: s.boards, sectors: s.sectors, markets: s.markets, stockRead: s.stockRead, movers: s.movers });
  if (s.toolVerdicts && typeof JHToolVerdicts !== 'undefined') JHToolVerdicts.set(s.toolVerdicts);
  document.body.classList.toggle('mac', s.platform === 'darwin');
  $('#layout-1').innerHTML = JHIcon('layout1'); $('#layout-2').innerHTML = JHIcon('layout2'); $('#layout-4').innerHTML = JHIcon('layout4'); $('#chart-menu').innerHTML = JHIcon('tools');
  applyPrefs(); renderSidebar(); renderTabs(); renderStatus(); renderTape();
  // drag any icon of the GO / Chart / coloured block to a new place (mouse: press and move; touch: hold, then drag)
  if (typeof JHToolCats !== 'undefined') JHToolCats.dragSort($('#side-scroll'), {
    item: '#quick-items .q-drag', idOf: (el) => el.dataset.icon, scroller: $('#side-scroll'),
    onStart: () => { try { closePicker(); } catch (e) {} },
    onEnd: (changed, ids) => {
      if (changed) { S.prefs.iconOrder = { order: ids, ts: Date.now() }; jh.setIconOrder(S.prefs.iconOrder); }
      if (changed || S.sidebarPending) renderSidebar();
    },
  });
  if (typeof JHWatchRail !== 'undefined') window.jhWatchRail = JHWatchRail.mount({ bar: $('#wr-bar'), panel: $('#wr-panel'), load: () => jh.watchlists(),
    open: (href, title) => jh.open({ type: 'page', href, title }), width: (w) => { document.body.classList.toggle('wr-open', w > 0); jh.setWatchPanel(w); } });
  // his order of the watchlist icons, the same on the site, his phone and this computer: the newer copy stays
  if (typeof JHNames !== 'undefined' && jh.names) { const got = (d) => { if (d) JHNames.take(d); }; JHNames.on(() => { if (window.jhWatchRail) window.jhWatchRail.redraw(true); }); jh.onNames(got); jh.names().then(got).catch(() => {}); }   // the names he gave, from the pages: the bar shows them at once
  if (typeof JHWatchRail !== 'undefined' && jh.watchIcons) {
    const newer = (o) => { if (o && JHWatchRail.take(o)) window.jhWatchRail.redraw(); };
    JHWatchRail.onKeep((p) => jh.setWatchIcons(p)); jh.onWatchIcons(newer);
    jh.watchIcons().then((o) => { newer(o); const p = JHWatchRail.pins(); if (o && p.ts > o.ts) jh.setWatchIcons(p); }).catch(() => {});
  }
  jh.onTabs((t) => { S.tabs = t; renderTabs(); });
  jh.onIndex((x) => { S.index = x.index; S.source = x.source; sidebarSoon(); renderStatus(); });
  jh.onPrefs((p) => { const favChanged = JSON.stringify([p.favorites, p.favColors, p.favFilter, p.recent, p.workspaces, p.iconOrder]) !== JSON.stringify([S.prefs.favorites, S.prefs.favColors, S.prefs.favFilter, S.prefs.recent, S.prefs.workspaces, S.prefs.iconOrder]); S.prefs = p; applyPrefs(); if (favChanged) renderSidebar(); });
  jh.onWatch((w) => { S.watch = w; sidebarSoon(); renderTape(); });
  jh.onTape((t) => { S.tape = t; renderTape(); });
  jh.onMovers((m) => { S.movers = m; renderTape(); });
  jh.onAlerts((a) => { S.alerts = a; sidebarSoon(); });
  jh.onBoards((b) => { S.boards = b; if (!document.querySelector('.paask, .wsask')) sidebarSoon(); });
  jh.onStockRead((x) => { S.stockRead = x; if (!document.querySelector('.paask, .wsask')) sidebarSoon(); });
  jh.onMarkets((x) => { S.markets = x; if (!document.querySelector('.paask, .wsask')) sidebarSoon(); renderTape(); });
  jh.onToolVerdicts((d) => { if (typeof JHToolVerdicts !== 'undefined' && JHToolVerdicts.set(d) && S.qpanel) { S.qpanelHtml = null; renderQuickPanel(); } });
  jh.onSectors((x) => { S.sectors = x; if (!document.querySelector('.paask, .wsask')) sidebarSoon(); });
  jh.onBrief((b) => { S.brief = b; if (!document.querySelector('.paask, .wsask')) sidebarSoon(); });
  jh.onPaAsk((q) => { S.paAsk = q || {}; S.wsAsk = false; if (document.body.classList.contains('side-collapsed')) jh.setSidebar(false); if ((S.prefs.collapsedSections || []).includes('_alerts')) { jh.setSection('_alerts', false); S.prefs.collapsedSections = S.prefs.collapsedSections.filter(x => x !== '_alerts'); } renderSidebar(); const f = document.querySelector('.paask'); if (f) f.scrollIntoView({ block: 'nearest' }); });
  jh.onWsAsk(() => { S.wsAsk = true; if (document.body.classList.contains('side-collapsed')) jh.setSidebar(false); if ((S.prefs.collapsedSections || []).includes('_ws')) { jh.setSection('_ws', false); S.prefs.collapsedSections = S.prefs.collapsedSections.filter(x => x !== '_ws'); } renderSidebar(); const f = document.querySelector('.wsask'); if (f) f.scrollIntoView({ block: 'nearest' }); });
  jh.onUpdate((u) => { S.update = u; renderStatus(); });
  $('#stage-hint').textContent = '';
})();
