// A US figure the calendar's provider has not filled in is taken from where it is published: FRED, which carries the Labor
// Department, Census, BEA and the regional Feds within minutes to hours. Only the exact period a row names is used, never an older one.
// Rows are the calendar's own: [date time UTC, country, name, impact, before, expected, actual, unit]. Pure but for `read`.
const MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
// name: [series, how, divided by]. v the level, d the change, m on the month, y on the year, a the average of four weeks.
const MAP = {
  'initial jobless claims': ['ICSA', 'v', 1000], 'jobless claims 4-week average': ['ICSA', 'a', 1000], 'continuing jobless claims': ['CCSA', 'v', 1000],
  'non farm payrolls': ['PAYEMS', 'd'], 'nonfarm payrolls private': ['USPRIV', 'd'], 'manufacturing payrolls': ['MANEMP', 'd'], 'government payrolls': ['USGOVT', 'd'], 'unemployment rate': ['UNRATE', 'v'], 'u-6 unemployment rate': ['U6RATE', 'v'], 'participation rate': ['CIVPART', 'v'], 'average hourly earnings mom': ['CES0500000003', 'm'], 'average hourly earnings yoy': ['CES0500000003', 'y'], 'average weekly hours': ['AWHAETP', 'v'],
  'jolts job openings': ['JTSJOL', 'v', 1000], 'jolts job quits': ['JTSQUL', 'v', 1000],
  'cpi s.a': ['CPIAUCSL', 'v'], 'cpi': ['CPIAUCNS', 'v'], 'inflation rate mom': ['CPIAUCSL', 'm'], 'inflation rate yoy': ['CPIAUCNS', 'y'], 'core inflation rate mom': ['CPILFESL', 'm'], 'core inflation rate yoy': ['CPILFENS', 'y'],
  'ppi mom': ['PPIFIS', 'm'], 'ppi yoy': ['PPIFID', 'y'], 'core ppi mom': ['PPIFES', 'm'], 'import prices mom': ['IR', 'm'], 'import prices yoy': ['IR', 'y'], 'export prices mom': ['IQ', 'm'],
  'pce price index mom': ['PCEPI', 'm'], 'pce price index yoy': ['PCEPI', 'y'], 'core pce price index mom': ['PCEPILFE', 'm'], 'core pce price index yoy': ['PCEPILFE', 'y'], 'personal income mom': ['PI', 'm'], 'personal spending mom': ['PCE', 'm'],
  'retail sales mom': ['RSAFS', 'm'], 'retail sales yoy': ['RSAFS', 'y'], 'retail sales ex autos mom': ['RSFSXMV', 'm'],
  'industrial production mom': ['INDPRO', 'm'], 'industrial production yoy': ['INDPRO', 'y'], 'manufacturing production mom': ['IPMAN', 'm'], 'capacity utilization': ['TCU', 'v'],
  'durable goods orders mom': ['DGORDER', 'm'], 'durable goods orders ex transp mom': ['ADXTNO', 'm'], 'durable goods orders ex defense mom': ['ADXDNO', 'm'], 'factory orders mom': ['AMTMNO', 'm'], 'business inventories mom': ['BUSINV', 'm'], 'construction spending mom': ['TTLCONS', 'm'],
  'housing starts': ['HOUST', 'v', 1000], 'housing starts mom': ['HOUST', 'm'], 'building permits': ['PERMIT', 'v', 1000], 'building permits mom': ['PERMIT', 'm'], 'new home sales': ['HSN1F', 'v', 1000], 'new home sales mom': ['HSN1F', 'm'], 's&p/case-shiller home price yoy': ['SPCS20RNSA', 'y'],
  'gdp growth rate qoq': ['A191RL1Q225SBEA', 'v'], 'gdp price index qoq': ['A191RI1Q225SBEA', 'v'], 'current account': ['IEABC', 'v', 1000],
  'balance of trade': ['BOPGSTB', 'v', 1000], 'exports': ['BOPTEXP', 'v', 1000], 'imports': ['BOPTIMP', 'v', 1000], 'budget balance': ['MTSDS133FMS', 'v', 1000],
  'ny empire state manufacturing index': ['GACDISA066MSFRBNY', 'v'], 'philadelphia fed manufacturing index': ['GACDFSA066MSFRBPHI', 'v'], 'chicago fed national activity index': ['CFNAI', 'v'], 'dallas fed manufacturing index': ['BACTSAMFRBDAL', 'v'],
};
// The day a series dates a row's period by: "(Dec/26)" the week's own end, "(Nov)" the month's first, "(Q3)" the quarter's first.
export function periodDay(name, at) {
  const m = /\(([^)]*)\)\s*$/.exec(name), p = m && m[1]; if (!p) return '';
  const on = new Date(at), y = on.getUTCFullYear(), mo = on.getUTCMonth(), w = /^([A-Z][a-z]{2})(?:\/(\d{1,2}))?$/.exec(p), q = /^Q([1-4])$/.exec(p), z = (x) => String(x).padStart(2, '0');
  if (q) { const s = (q[1] - 1) * 3; return `${s > mo ? y - 1 : y}-${z(s + 1)}-01`; }
  const i = w ? MON.indexOf(w[1]) : -1; if (i < 0) return '';
  return `${i > mo ? y - 1 : y}-${z(i + 1)}-${w[2] ? z(w[2]) : '01'}`;
}
// pts: [["2026-12-26", 181000], ...] oldest first.
export function figure([, how, by = 1], pts, day) {
  const i = pts.findIndex((x) => x[0] === day); if (i < 0) return null;
  if (how === 'a') { const w = pts.slice(i - 3, i + 1); return i < 3 || Date.parse(w[3][0]) - Date.parse(w[0][0]) !== 21 * 864e5 ? null : +(w.reduce((a, x) => a + x[1], 0) / 4 / by).toFixed(2); }
  const v = pts[i][1], back = how === 'y' ? 12 : 1, o = how === 'v' ? 0 : i >= back ? pts[i - back] : null;
  if (o === null || (how !== 'v' && !isFinite(o[1]))) return null;
  if (how === 'y' && o[0].slice(5) !== day.slice(5)) return null;                       // a month is missing in between: no figure rather than a wrong one
  const r = how === 'v' ? v / by : how === 'd' ? (v - o[1]) / by : (v / o[1] - 1) * 100;
  return isFinite(r) ? +r.toFixed(how === 'm' || how === 'y' ? 1 : by > 1 ? 3 : 2) : null;
}
const at = (r) => Date.parse(r[0].slice(0, 10) + 'T' + (r[0].slice(11, 16) || '18:00') + ':00Z');
export const owed = (rows, now = Date.now()) => rows.filter((r) => r[1] === 'US' && (r[6] == null || r[6] === '') && at(r) < now - 90000 && at(r) > now - 12 * 864e5 && MAP[key(r)] && periodDay(r[2], at(r)));
const key = (r) => String(r[2]).replace(/\s*\([^)]*\)\s*$/, '').trim().toLowerCase();
export async function fill(rows, read, now = Date.now()) {
  const l = owed(rows, now); if (!l.length) return null;
  const ids = [...new Set(l.map((r) => MAP[key(r)][0]))], got = new Map();
  await Promise.all(ids.map((id) => read('fred:' + id).then((b) => got.set(id, b), () => {})));
  let n = 0; const out = new Map();
  for (const r of l) { const m = MAP[key(r)], p = got.get(m[0]), v = p ? figure(m, p, periodDay(r[2], at(r))) : null; if (v != null) { out.set(r, [...r.slice(0, 6), v, ...r.slice(7)]); n++; } }
  return n ? rows.map((r) => out.get(r) || r) : null;
}
