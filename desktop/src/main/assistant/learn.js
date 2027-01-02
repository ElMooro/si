'use strict';
// How the assistant gets better by itself, on his computer, once a day while the computer is free:
//   1. it makes up questions from today's JustHodl documents, answers them, and grades itself by code: did it look in the right tool, and
//      does the answer hold the right figure? Where it looked in the wrong tool it learns which words belong to which tool.
//   2. it checks the day's headlines against JustHodl's data and keeps count of which sources were right.
//   3. once a week it takes its fixed test (exam.js). It never practises on those questions.
// Every lesson about tools has to pass a check before it stays: with it, no more of the test's questions may look in the wrong tool than
// without it. Otherwise it is thrown out again, and the diary says so.
const { READERS, read, words } = require('./facts');
const { numbers, fits } = require('./numbers');
const { source, QUESTIONS, CLAIMS, grade } = require('./exam');
const { check } = require('./check');
const DAY = 86400000, clone = (x) => JSON.parse(JSON.stringify(x));
// where the test's questions must look: code only, a second's work. -> how many find their tool
function rightTool(A) { let ok = 0, of = 0; for (const Q of QUESTIONS) { if (!Q.need || Q.part !== 'tools') continue; const k = TOOL[Q.id]; if (!k) continue; of++; if (A.tools.find(Q.q, 3).some((t) => t.k === k)) ok++; } return { ok, of }; }
const TOOL = { crisis: 'data/crisis-score.json', regime: 'data/regime-verdict.json', canaries: 'data/canary-warroom.json', decide: 'data/decision-desk.json', trades: 'data/best-trades.json', plumbing: 'data/plumbing-gauges.json', fedbuy: 'data/fed-buying.json', boj: 'data/central-banks.json', smart: 'data/smart-money-footprints.json', margin: 'data/leverage-pulse.json', world: 'data/world-indices.json', gate: 'data/buy-check.json', jobless: 'data/unemployment.json', surprise: 'data/surprise-index.json', fomc: 'data/econ-forecasts.json' };

class Learner {
  constructor({ assistant, memory, web, free, log = () => {}, now = Date.now, rnd = Math.random, onChange = () => {} }) { Object.assign(this, { A: assistant, memory, web, free, log, now, rnd, onChange }); this.at = null; }
  say(x) { this.at = x; this.onChange(); }
  // one day's practice; free() false = he is back, or the battery is low: it stops and goes on another time
  async practise(n = 8) {
    const M = this.memory, before = clone(M.d.route), was = rightTool(this.A), out = { asked: 0, right: 0, tool: 0, learned: [] }, exam = new Set(QUESTIONS.map((q) => q.q.toLowerCase()));
    const keys = Object.keys(READERS).filter((k) => !/freshness|finviz|calendar|portfolio/.test(k));
    for (let i = 0; i < n && this.free(); i++) {
      const k = keys[Math.floor(this.rnd() * keys.length)], d = await this.A.doc(k); if (!d) continue;
      const F = read(k, d, '', { most: 9 }).filter((f) => numbers(f.t).some((x) => !Number.isInteger(x.v) || x.v > 12) && f.t.length < 300); if (!F.length) continue; const f = F[Math.floor(this.rnd() * Math.min(5, F.length))]; this.say({ what: 'practice', i: i + 1, of: n });
      let q = ''; try { q = JSON.parse((await this.A.model.ask([{ role: 'system', content: 'Write the one short question a person would ask in everyday words that the statement answers. Name the subject. Do not give any figure or date from the statement.' }, { role: 'user', content: `Statement from the tool "${f.n}": ${f.t}` }], { most: 70, temp: .7, schema: { type: 'object', properties: { question: { type: 'string', maxLength: 160 } }, required: ['question'] } })).text).question.trim(); } catch (e) { continue; }
      if (!q || exam.has(q.toLowerCase()) || words(q).length < 2 || numbers(q).some((x) => numbers(f.t).some((y) => fits(x, y)))) continue;
      out.asked++; const found = this.A.tools.find(q, 3).some((t) => t.k === k), X = numbers(f.t).filter((x) => !Number.isInteger(x.v) || x.v > 12), ok = async () => { const a = await this.A.ask(q, { mode: 'ask' }), t = a.parts.map((p) => p.t).join(' '); return X.some((x) => numbers(t).some((y) => fits(y, x))); };
      let good = await ok().catch(() => false); if (found) out.tool++;
      if (!found) { const W = [...new Set(words(q))].filter((w) => !/\d/.test(w)).slice(0, 8); M.steer(W, k, 2); if (this.A.tools.find(q, 3).some((t) => t.k === k) && this.free()) { const g2 = await ok().catch(() => false); if (g2) { out.learned.push({ q, n: f.n }); good = good || g2; } else M.steer(W, k, -2); } }
      if (good) out.right++;
    }
    const is = rightTool(this.A); if (is.ok < was.ok) { M.d.route = before; out.thrown = out.learned.length; out.learned = []; M.lesson('What it learned today about where to look made its test worse, so it was thrown out.'); }
    for (const l of out.learned) M.lesson(`Learned that a question like "${l.q}" is answered by ${l.n}.`);
    M.count('practice', out.asked); M.count('practiceRight', out.right); M.count('learned', out.learned.length); M.save(); return out;
  }
  // the day's headlines against the charts: which sources can be believed on figures
  async headlines(most = 60) {
    const L = (await this.web.feeds().catch(() => [])).filter((x) => x.day && this.now() - Date.parse(x.day) < 3 * DAY).slice(0, 400), t = { confirmed: 0, contradicted: 0, unchecked: 0 }; let n = 0;
    for (const x of L) { if (n >= most || !this.free()) break; for (const s of [x.title, ...(x.sum ? x.sum.split(/(?<=[.!?])\s+/).slice(0, 3) : [])]) { if (!numbers(s).length) continue; const c = await check(s, { seen: Date.parse(x.day + 'T18:00Z'), get: (y) => this.A.series.points(y, true), now: this.now() }).catch(() => null); if (!c) continue; t[c.v]++; if (c.v !== 'unchecked') { n++; this.memory.outlet(x.by, c.v); } } }
    this.memory.count('webClaims', t.confirmed + t.contradicted + t.unchecked); this.memory.count('webChecked', t.confirmed + t.contradicted); if (t.confirmed + t.contradicted) this.memory.lesson(`Checked ${t.confirmed + t.contradicted} figures from today's news against your charts: ${t.confirmed} right, ${t.contradicted} wrong.`); this.memory.save(); return t;
  }
  async exam({ stop = () => false } = {}) {
    const by = {}, miss = [], t0 = this.now(), X = source(this.A); let i = 0;
    const put = (part, ok, q, why) => { const b = by[part] || (by[part] = [0, 0]); b[1]++; if (ok) b[0]++; else miss.push({ q, why }); }, of = QUESTIONS.length + CLAIMS.length;
    for (const Q of QUESTIONS) { if (stop()) return null; this.say({ what: 'exam', i: ++i, of }); let need = null; try { need = Q.need ? await Q.need(X) : null; } catch (e) { put(Q.part, false, Q.q, 'the right answer could not be read'); continue; } try { const a = await this.A.ask(Q.q, { chat: Q.before ? [Q.before] : [] }), g = grade(Q, a, need); put(Q.part, g.ok, Q.q, g.why); } catch (e) { put(Q.part, false, Q.q, e.message); } }
    for (const [t, w] of CLAIMS) { if (stop()) return null; this.say({ what: 'exam', i: ++i, of }); const r = await check(t, { seen: this.now(), get: (s) => this.A.series.points(s, true), now: this.now() }).catch(() => ({ v: '' })); put('claims', r.v === w, t, `said ${r.v}`); }
    const ok = Object.values(by).reduce((a, b) => a + b[0], 0), r = { at: this.now(), ok, of, by, miss: miss.slice(0, 20), ms: this.now() - t0, model: this.A.model.what.name }; this.memory.d.tests = [...this.memory.d.tests, r].slice(-120); this.memory.lesson(`Took its fixed test: ${ok} of ${of} right.`); this.memory.save(); this.say(null); return r;
  }
  // called every few minutes; does what is due
  async round() {
    if (!this.free() || this.on) return; this.on = true; const M = this.memory, day = new Date(this.now()).toDateString();
    try {
      const T = M.d.tests; if (!T.length || this.now() - T[T.length - 1].at > 7 * DAY) { await this.exam({ stop: () => !this.free() }); return; }
      // once a day each: the news read, and a round of questions. A round he cuts short is tried again, four times at most; a whole round counts however few questions it gave
      if (M.d.practised !== day) {
        if (M.d.newsRead !== day) { M.d.newsRead = day; M.save(); await this.headlines(); }
        const t = M.d.tried && M.d.tried.day === day ? M.d.tried : { day, n: 0 }, p = await this.practise(); t.n++; M.d.tried = t; if (p.asked >= 4 || this.free() || t.n >= 4) M.d.practised = day; M.save();
      }
    } catch (e) { this.log(`assistant practice: ${e.message}`); } finally { this.on = false; this.say(null); }
  }
}
module.exports = { Learner, rightTool, TOOL };
