export const num = (v) => (typeof v === 'number' && isFinite(v) ? v : typeof v === 'string' && v.trim() !== '' && isFinite(+v) ? +v : null);
export function px(v) {
  v = num(v); if (v == null) return '–';
  const a = Math.abs(v), d = a >= 100000 ? 0 : a >= 1 ? 2 : a >= 0.01 ? 4 : 6;
  return v.toLocaleString('en-US', { minimumFractionDigits: d, maximumFractionDigits: d });
}
// Percent already in percent; the minus is a real minus sign so columns line up.
export function pct(v, d = 2, plus = true) { v = num(v); if (v == null) return '–'; const t = Math.abs(v) >= 1000 ? Math.round(Math.abs(v)).toLocaleString('en-US') : Math.abs(v).toFixed(d); return (v < 0 && t !== (0).toFixed(d) ? '−' : plus && v > 0 && t !== (0).toFixed(d) ? '+' : '') + t + '%'; }
export function big(v, cur = '') {
  v = num(v); if (v == null) return '–';
  const a = Math.abs(v), s = v < 0 ? '−' : '';
  const [n, u] = a >= 1e12 ? [a / 1e12, 'T'] : a >= 1e9 ? [a / 1e9, 'B'] : a >= 1e6 ? [a / 1e6, 'M'] : a >= 1e3 ? [a / 1e3, 'K'] : [a, ''];
  return s + cur + (n >= 100 || !u ? n.toFixed(0) : n >= 10 ? n.toFixed(1) : n.toFixed(2)) + u;
}
export const tone = (v) => (num(v) == null || +(+v).toFixed(2) === 0 ? 'flat' : v > 0 ? 'up' : 'dn');
export function ago(ms, now = Date.now()) {
  const s = Math.max(0, (now - ms) / 1000);
  if (s < 45) return 'now';
  if (s < 3600) return Math.round(s / 60) + 'm';
  if (s < 86400) return Math.round(s / 3600) + 'h';
  if (s < 86400 * 7) return Math.round(s / 86400) + 'd';
  return new Date(ms).toLocaleDateString('en-US', { timeZone: 'America/Chicago', month: 'short', day: 'numeric' });
}
export const day = (d) => { const t = typeof d === 'number' ? new Date(d) : new Date(String(d).length === 10 ? d + 'T12:00:00Z' : d); return isNaN(t) ? '' : t.toLocaleDateString('en-US', { timeZone: 'America/Chicago', month: 'short', day: 'numeric' }); };
export const dayYear = (d) => { const t = new Date(String(d).length === 10 ? d + 'T12:00:00Z' : d); return isNaN(t) ? '' : t.toLocaleDateString('en-US', { timeZone: 'America/Chicago', month: 'short', day: 'numeric', year: 'numeric' }); };
export const clock = (ms) => new Date(ms).toLocaleTimeString('en-US', { timeZone: 'America/Chicago', hour: 'numeric', minute: '2-digit' });
export const cap = (s) => { s = String(s || ''); return s.charAt(0).toUpperCase() + s.slice(1); };
export const low = (s) => cap(String(s || '').toLowerCase());
