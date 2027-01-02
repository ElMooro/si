// Favourites with colour tags. One list of ids keeps the order he chose; a map gives each id a colour.
// The menu shows them grouped by colour (red first, then orange, yellow, green, blue, then untagged),
// keeping his order inside each colour. UMD: used by the main process, the sidebar, the search box and tests.
(function (root, factory) {
  if (typeof module === 'object' && module.exports) module.exports = factory();
  else root.JHFavs = factory();
}(typeof self !== 'undefined' ? self : this, function () {
  'use strict';

  // Bright highlighter tones, most important first.
  var COLORS = [
    { key: 'red', name: 'Red', hint: 'Very important', hex: '#ff2d55' },
    { key: 'orange', name: 'Orange', hint: 'Important', hex: '#ff8f1f' },
    { key: 'yellow', name: 'Yellow', hint: '', hex: '#ffea00' },
    { key: 'green', name: 'Green', hint: '', hex: '#3dff5a' },
    { key: 'blue', name: 'Blue', hint: '', hex: '#1fb4ff' },
  ];
  var KEYS = COLORS.map(function (c) { return c.key; });

  function isColor(c) { return KEYS.indexOf(c) >= 0; }
  function rank(c) { var i = KEYS.indexOf(c); return i < 0 ? KEYS.length : i; }
  function colorOf(colors, id) { var c = colors && colors[id]; return isColor(c) ? c : ''; }
  function hexOf(c) { var i = KEYS.indexOf(c); return i < 0 ? '' : COLORS[i].hex; }

  // Clean what was saved: unique string ids, colours only for ids still in the list.
  function clean(favorites, colors) {
    var seen = {}, ids = [], out = {};
    (Array.isArray(favorites) ? favorites : []).forEach(function (id) {
      if (typeof id === 'string' && id && !seen[id]) { seen[id] = 1; ids.push(id); }
    });
    ids.forEach(function (id) { var c = colorOf(colors, id); if (c) out[id] = c; });
    return { favorites: ids, colors: out };
  }

  // Display order: by colour, then by his order.
  function sorted(favorites, colors) {
    return (favorites || []).map(function (id, i) { return { id: id, i: i, r: rank(colorOf(colors, id)) }; })
      .sort(function (a, b) { return a.r - b.r || a.i - b.i; })
      .map(function (x) { return x.id; });
  }

  // filter: '' = all, a colour key = only that colour, 'none' = untagged.
  function visible(favorites, colors, filter) {
    var s = sorted(favorites, colors);
    if (!filter) return s;
    return s.filter(function (id) { var c = colorOf(colors, id); return filter === 'none' ? !c : c === filter; });
  }

  function counts(favorites, colors) {
    var n = { all: 0, none: 0 };
    KEYS.forEach(function (k) { n[k] = 0; });
    (favorites || []).forEach(function (id) { var c = colorOf(colors, id); n.all++; n[c || 'none']++; });
    return n;
  }

  // Tag (or untag with '') an id; adds it if it isn't a favourite yet.
  // A newly tagged page goes to the top of its colour.
  function setColor(favorites, colors, id, color) {
    var f = (favorites || []).slice(), c = Object.assign({}, colors || {});
    var was = colorOf(c, id), now = isColor(color) ? color : '';
    var at = f.indexOf(id);
    if (now) c[id] = now; else delete c[id];
    if (at < 0) { if (now) f.unshift(id); else f.push(id); }
    else if (now && now !== was) { f.splice(at, 1); f.unshift(id); }
    return { favorites: f, colors: c };
  }

  function remove(favorites, colors, id) {
    var c = Object.assign({}, colors || {});
    delete c[id];
    return { favorites: (favorites || []).filter(function (x) { return x !== id; }), colors: c };
  }

  // Move one step up (-1) or down (+1) among the pages of the same colour.
  function step(favorites, colors, id, dir) {
    var f = (favorites || []).slice(), c = colorOf(colors, id);
    var same = sorted(f, colors).filter(function (x) { return colorOf(colors, x) === c; });
    var k = same.indexOf(id), j = k + (dir < 0 ? -1 : 1);
    if (k < 0 || j < 0 || j >= same.length) return f;
    var a = f.indexOf(id), b = f.indexOf(same[j]);
    f[a] = same[j]; f[b] = id;
    return f;
  }

  // Drop id just before (or after) target. Only inside one colour, so the colour order always holds.
  function place(favorites, colors, id, target, after) {
    var f = (favorites || []).slice();
    if (id === target || f.indexOf(id) < 0 || f.indexOf(target) < 0) return f;
    if (colorOf(colors, id) !== colorOf(colors, target)) return f;
    f.splice(f.indexOf(id), 1);
    var t = f.indexOf(target);
    f.splice(after ? t + 1 : t, 0, id);
    return f;
  }

  return { COLORS: COLORS, KEYS: KEYS, isColor: isColor, rank: rank, colorOf: colorOf, hexOf: hexOf, clean: clean,
    sorted: sorted, visible: visible, counts: counts, setColor: setColor, remove: remove, step: step, place: place };
}));
