// Colour tags from the Economic calendar panel (Khalid 2026-12-21: "In Economic calendar i should be able to color tag
// anyone i want also i should be able to see all the tickers and data based on color tag ... a watchlist that have
// everything i tagged red"). The tags live in the site's chart watchlist document (jh-color-tags.js on justhodl.ai), so
// the app reads and writes them through the loaded chart page; each colour's list is that colour's list in the chart's
// own watchlist, with its live data. Pure helpers here; main.js runs the scripts in the chart page.
'use strict';

const COLORS = ['red', 'blue', 'green', 'orange', 'purple', 'cyan', 'pink'];
const SYM = /^[A-Za-z0-9^=!:._\-\/ ]{1,40}$/;

function isColor(c) { return COLORS.includes(c); }
// '' removes a tag; anything else must be one of the seven colours. null = not valid.
function cleanColor(c) { if (c === '' || c == null) return ''; return isColor(c) ? c : null; }
function str(v, n) { return v == null ? '' : String(v).replace(/[\u0000-\u001f]/g, ' ').trim().slice(0, n); }
// A release ({ k: 'e', country, title, sym?, what? }) or a ticker ({ k: 't', sym }). null = not valid.
function cleanItem(it) {
  if (!it || typeof it !== 'object') return null;
  const sym = str(it.sym, 40);
  if (sym && !SYM.test(sym)) return null;
  if (it.k === 'e') {
    const title = str(it.title, 140);
    if (!title) return null;
    return { k: 'e', country: str(it.country, 40), title, sym, what: str(it.what, 80) };
  }
  if (it.k === 't') return sym ? { k: 't', sym } : null;
  return null;
}
const jsGet = () => '(function(){try{return window.JHColorTags?JSON.parse(JSON.stringify(window.JHColorTags.snapshot())):null}catch(e){return null}})()';
const jsSet = (item, color) => `(function(){try{return window.JHColorTags?!!window.JHColorTags.set(${JSON.stringify(item)},${JSON.stringify(color)}):'wait'}catch(e){return 'error'}})()`;
const jsOpen = (color) => `(function(){try{return window.JHColorTags?!!window.JHColorTags.openList(${JSON.stringify(color)}):'wait'}catch(e){return 'error'}})()`;

// The same key the site uses for a release (jh-color-tags.js eventKey): country + name without the month or quarter.
const PERIOD = /\((?:(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*\.?(?:\s*[\/\-]?\s*\d{2,4})?|q[1-4](?:\s*\d{2,4})?|h[12]|\d{4})\)/gi;
function eventKey(country, title) {
  return 'e:' + String(country || '').trim().toUpperCase() + '|' + String(title == null ? '' : title).replace(PERIOD, ' ').toLowerCase().replace(/\s+/g, ' ').trim();
}

module.exports = { COLORS, isColor, cleanColor, cleanItem, jsGet, jsSet, jsOpen, eventKey };
