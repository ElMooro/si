// Search over everything the app can open (chart desks, pages, engines, actions).
// UMD: required by the main process and tests, loaded by a <script> tag in the palette.
(function (root, factory) {
  if (typeof module === 'object' && module.exports) module.exports = factory();
  else root.JHSearch = factory();
}(typeof self !== 'undefined' ? self : this, function () {
  'use strict';

  function norm(s) {
    return String(s || '').toLowerCase().normalize('NFKD').replace(/[̀-ͯ]/g, '').replace(/[^a-z0-9$&%. ]+/g, ' ').replace(/\s+/g, ' ').trim();
  }

  // Score one field against one query word. Higher is better, 0 = no match.
  function scoreWord(field, word) {
    if (!field || !word) return 0;
    if (field === word) return 100;
    if (field.startsWith(word)) return 80;
    const at = field.indexOf(' ' + word);
    if (at >= 0) return 75;
    if (field.indexOf(word) >= 0) return 45;
    // in-order letters (e.g. "cbe" -> credit before equity), only for 3+ letters
    if (word.length >= 2) {
      const initials = field.split(' ').map(w => w[0]).join('');
      if (initials.startsWith(word)) return 55;
    }
    if (word.length >= 3) {
      let i = 0;
      for (const ch of field) { if (ch === word[i]) { i++; if (i === word.length) return 18; } }
    }
    return 0;
  }

  // item: { title, subtitle, keywords, kind } ; returns 0 when any query word matches nothing.
  function scoreItem(item, query) {
    const words = norm(query).split(' ').filter(Boolean);
    if (!words.length) return 1;
    const title = norm(item.title);
    const extra = norm([item.subtitle, item.keywords, item.label].filter(Boolean).join(' '));
    let total = 0;
    for (const w of words) {
      const t = scoreWord(title, w);
      const e = scoreWord(extra, w) * 0.6;
      const best = Math.max(t, e);
      if (best <= 0) return 0;
      total += best;
    }
    const boost = { action: 6, desk: 16, page: 4, engine: 0, tab: 12 }[item.kind] || 0;
    return total / words.length + boost - Math.min(title.length, 60) * 0.05;
  }

  function search(items, query, limit) {
    const out = [];
    for (const it of items) {
      const s = scoreItem(it, query);
      if (s > 0) out.push({ item: it, score: s });
    }
    out.sort((a, b) => b.score - a.score || String(a.item.title).localeCompare(String(b.item.title)));
    return out.slice(0, limit || 60).map(r => r.item);
  }

  return { norm: norm, scoreItem: scoreItem, search: search };
}));
