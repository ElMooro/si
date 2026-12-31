// A heat map's rectangles: each as large as its size says and as close to a square as it can be (the usual squarified order), so
// the largest company stands top left. Pure, tested in test/screens.test.mjs.
export function squarify(items, x, y, w, h) {
  const all = items.filter((i) => i.v > 0), total = all.reduce((s, i) => s + i.v, 0), out = []; if (!total || w <= 0 || h <= 0) return out;
  const k = w * h / total, l = all.map((i) => ({ i, a: i.v * k })).sort((a, b) => b.a - a.a);
  const worst = (row, sum, side) => { const s2 = sum * sum, d2 = side * side; return Math.max(d2 * row[0].a / s2, s2 / (d2 * row[row.length - 1].a)); };
  let row = [], sum = 0;
  const lay = () => { const wide = w >= h, side = wide ? h : w, t = sum / side; let at = wide ? y : x; for (const c of row) { const len = c.a / t; out.push(wide ? { i: c.i, x, y: at, w: t, h: len } : { i: c.i, x: at, y, w: len, h: t }); at += len; } if (wide) { x += t; w -= t; } else { y += t; h -= t; } row = []; sum = 0; };
  for (const c of l) { const side = Math.min(w, h); if (row.length && worst(row, sum, side) < worst([...row, c], sum + c.a, side)) lay(); row.push(c); sum += c.a; }
  if (row.length) lay();
  return out;
}
// The S&P 500 as sectors, each with its stocks; head = the room of a sector's name.
export function sectors(tiles, w, h, head = 17, gap = 2) {
  const by = new Map(); for (const t of tiles) { if (!by.has(t.g)) by.set(t.g, []); by.get(t.g).push(t); }
  return squarify([...by].map(([g, l]) => ({ g, l, v: l.reduce((s, t) => s + t.v, 0) })), 0, 0, w, h).map((s) => { const named = s.w > 46 && s.h > 52, top = named ? head : 0; return { g: s.i.g, x: s.x, y: s.y, w: s.w, h: s.h, named, t: squarify(s.i.l, s.x + gap / 2, s.y + gap / 2 + top, s.w - gap, s.h - gap - top) }; });
}
export const at = (rects, x, y) => rects.find((r) => x >= r.x && x < r.x + r.w && y >= r.y && y < r.y + r.h) || null;
