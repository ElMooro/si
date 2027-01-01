// The map of the world, colored by whatever a screen measures (outlines: world.json, from assets/cds-world.json).
import W from './world.json';

export const VIEW = { '': [0, 0, 960, 415], Europe: [450, 27, 144, 110], 'Asia Pacific': [600, 74, 330, 232], 'Latin America': [205, 165, 190, 205], 'North America': [90, 20, 330, 180], 'Middle East, Africa': [427, 105, 219, 235] };
export function Globe({ rows, color, g, words, open }) {
  const b = VIEW[g] || VIEW[''], by = new Map(rows.map((r) => [r.i, r]));
  return <svg viewBox={b.join(' ')} class="globe" role="img" aria-label={words}>{Object.entries(W.p).map(([c, d]) => { const r = by.get(c); return <path key={c} d={d} fill={(r && color(r)) || 'var(--s1)'} stroke="var(--bg)" stroke-width={b[2] / 960 * 0.9} onClick={r ? () => open(r) : undefined} />; })}</svg>;
}
