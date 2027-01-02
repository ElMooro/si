// The New York stock market's day: open, early close, holidays. All arithmetic on New York days; words in the owner's time.
const NY = new Intl.DateTimeFormat('en-US', { timeZone: 'America/New_York', hourCycle: 'h23', year: 'numeric', month: 'numeric', day: 'numeric', hour: 'numeric', minute: 'numeric' });
export const nyParts = (ms) => { const p = {}; for (const x of NY.formatToParts(ms)) p[x.type] = +x.value; return p; };
const U = (y, m, d) => Date.UTC(y, m - 1, d), DAY = 86400000, wd = (t) => new Date(t).getUTCDay();
const nth = (y, m, day, k) => { const f = U(y, m, 1); return f + ((day - wd(f) + 7) % 7 + (k - 1) * 7) * DAY; };
const last = (y, m, day) => { const f = U(y, m + 1, 0); return f - ((wd(f) - day + 7) % 7) * DAY; };
function easter(y) { const a = y % 19, b = Math.floor(y / 100), c = y % 100, d = Math.floor(b / 4), e = b % 4, g = Math.floor((8 * b + 13) / 25), h = (19 * a + b - d - g + 15) % 30, i = Math.floor(c / 4), k = c % 4, l = (32 + 2 * e + 2 * i - h - k) % 7, m = Math.floor((a + 11 * h + 22 * l) / 451), n = h + l - 7 * m + 114; return U(y, Math.floor(n / 31), n % 31 + 1); }
const seen = new Map();
export function holidays(y) {
  if (seen.has(y)) return seen.get(y);
  const on = (t) => (wd(t) === 6 ? t - DAY : wd(t) === 0 ? t + DAY : t), h = new Map(), early = new Map();
  const ny = U(y, 1, 1); if (wd(ny) !== 6) h.set(on(ny), 'New Year\'s Day');           // on a Saturday the market takes no other day off
  h.set(nth(y, 1, 1, 3), 'Martin Luther King Day'); h.set(nth(y, 2, 1, 3), 'Presidents\' Day'); h.set(easter(y) - 2 * DAY, 'Good Friday'); h.set(last(y, 5, 1), 'Memorial Day');
  h.set(on(U(y, 6, 19)), 'Juneteenth'); h.set(on(U(y, 7, 4)), 'Independence Day'); h.set(nth(y, 9, 1, 1), 'Labor Day'); const th = nth(y, 11, 4, 4); h.set(th, 'Thanksgiving'); h.set(on(U(y, 12, 25)), 'Christmas');
  early.set(th + DAY, 1); for (const [m, d] of [[7, 3], [12, 24]]) { const t = U(y, m, d); if (wd(t) >= 1 && wd(t) <= 4 && !h.has(t)) early.set(t, 1); }
  seen.set(y, { h, early }); return seen.get(y);
}
const kind = (t) => { const d = new Date(t), { h, early } = holidays(d.getUTCFullYear()); return h.has(t) ? { shut: h.get(t) } : [0, 6].includes(d.getUTCDay()) ? { shut: 'weekend' } : { end: early.has(t) ? 13 * 60 : 16 * 60 }; };
// A New York clock time as a moment: the offset is read at the guess, so summer time takes care of itself.
const moment = (t, min) => { const g = t + min * 60000 + 5 * 3600000, p = nyParts(g), got = Date.UTC(p.year, p.month - 1, p.day, p.hour, p.minute); return g + (t + min * 60000 - got); };
export function session(now = Date.now(), tz = 'America/Chicago') {
  const p = nyParts(now), day = U(p.year, p.month, p.day), min = p.hour * 60 + p.minute, k = kind(day), hm = (ms) => new Intl.DateTimeFormat('en-US', { timeZone: tz, hour: 'numeric', minute: '2-digit' }).format(ms);
  if (!k.shut && min >= 570 && min < k.end) return { open: true, text: `Open until ${hm(moment(day, k.end))}` };
  let t = day; if (k.shut || min >= 570) do t += DAY; while (kind(t).shut);
  const n = Math.round((t - day) / DAY), at = hm(moment(t, 570)), when = n === 0 ? at : n === 1 ? `tomorrow ${at}` : `${new Date(t).toLocaleDateString('en-US', { timeZone: 'UTC', weekday: 'long' })} ${at}`;
  const why = k.shut && k.shut !== 'weekend' ? k.shut : '';
  return { open: false, early: !k.shut && k.end < 960, text: `${why ? 'Closed for ' + why : 'Closed'}, opens ${when}` };
}
// When that New York day ends, in seconds after its midnight (13:00 before some holidays).
export const endOf = (day) => (kind(day * 1000).end || 960) * 60;
export const tradingDay = (ms) => { const p = nyParts(ms); return !kind(U(p.year, p.month, p.day)).shut; };
// Where each five-minute price stands on a day's line. A stock that trades little has no price in some of them: the line keeps the clock.
export function slots(d) {
  const l = d.l; if (!d.inside || l.length < 2) return l.map((_, j) => j);
  const open = d.day + 570 * 60, from = l[0].t >= open && l[l.length - 1].t < d.day + endOf(d.day) ? open : l[0].t;
  return l.map((p) => Math.floor((p.t - from) / 300));
}
