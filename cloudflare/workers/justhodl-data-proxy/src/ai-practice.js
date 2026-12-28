// 2026-12-27 (Khalid: "keep training my model ... every day running 24 hours a day non stop", "just have it run hard i have a few laptops"):
// the desk between his coding AI's record and his computers. The record (scripts/code_ai/desk.py, our own service) leaves problems here;
// the JustHodl app on each of his computers borrows some, his model answers them there, and the answers come back as text. A problem is
// lent to one computer at a time, every delivery of answers is a paper of its own (nothing is overwritten), and nothing is run here.
//   PUT  {pc, answers, want, drop, computer}    his computers -> {units, auto, computers}
//   GET                                         -> {computers, packet:{id, units, made}, lent}
//   our service may play a computer named ffffffff.... to test the way: it is in no list and is never the first computer
//   GET  ?answers=1  |  PUT {packet} | {taken:[…]}   our service only
export const MOST_BYTES = 6000000, LEND_MS = 24 * 3600 * 1000, MOST_WANT = 200, KEEP_PC_MS = 30 * 86400000;
const K = { packet: "aipr:packet", lent: "aipr:lent", first: "aipr:first", pc: "aipr:pc:", ans: "aipr:ans:" };
// what it learned (scripts/code_ai/loop.py): the newest version that won its comparison, or null; the address in it opens for two days
const learned = (v) => (v && /^round \d{1,4}$/.test(v.name) && /^[0-9a-f]{64}$/.test(v.sha256) && +v.size > 0 && /^https:\/\/justhodl-ai[a-z0-9.-]*\.amazonaws\.com\/code-ai\/versions\//.test(v.url) ? { name: v.name, sha256: v.sha256, size: whole(v.size, 4e8), url: String(v.url).slice(0, 2000) } : null);
const PC = /^[0-9a-f]{12}$/, TEST = /^ffffffff[0-9a-f]{4}$/, TEST_LEND_MS = 40 * 60000, UNIT = /^[a-z0-9-]{1,40}$/;
const str = (x, n) => String(x == null ? "" : x).replace(/[\u0000-\u001f<>]/g, " ").trim().slice(0, n);
const whole = (x, most) => Math.max(0, Math.min(most, Math.round(+x || 0)));
const read = async (env, key, empty) => { const raw = await env.USER_DATA.get(key); try { return raw ? JSON.parse(raw) : empty; } catch (_) { return empty; } };
const put = (env, key, doc, o) => env.USER_DATA.put(key, JSON.stringify(doc), o);
async function names(env, prefix) { const out = []; let cursor; do { const p = await env.USER_DATA.list({ prefix, cursor }); out.push(...p.keys.map((k) => k.name)); cursor = p.list_complete ? null : p.cursor; } while (cursor && out.length < 3000); return out; }
async function computers(env) { const all = await Promise.all((await names(env, K.pc)).slice(0, 40).map((n) => read(env, n, null))); return all.filter(Boolean).sort((a, b) => b.seen - a.seen); }

export async function aiPractice(request, env, url, { resolveIdentity, corsHeaders, bodyOf, now = Date.now, dice = () => crypto.randomUUID() }) {
  const say = (status, doc) => new Response(JSON.stringify(doc), { status, headers: { ...corsHeaders(), "Content-Type": "application/json", "Cache-Control": "private, no-store", Vary: "Authorization" } });
  const who = await resolveIdentity(request, env), service = who.role === "service";
  if (who.role === "anon") return say(401, { error: "sign in to see this" });
  if (who.role !== "owner" && !service) return say(403, { error: "this belongs to one account" });
  if (!env.USER_DATA) return say(503, { error: "the desk is not reachable" });
  if (request.method === "GET") {
    if (url.searchParams.get("answers")) {
      if (!service) return say(403, { error: "for our own service" });
      const keys = (await names(env, K.ans)).slice(0, 400);
      return say(200, { answers: (await Promise.all(keys.map(async (key) => ({ key, ...(await read(env, key, {})) })))), computers: await computers(env) });
    }
    const [p, lent] = [await read(env, K.packet, null), await read(env, K.lent, {})];
    return say(200, { computers: await computers(env), packet: p && { id: p.id, made: p.made, auto: p.auto, version: p.version ? p.version.name : null, units: p.units.length }, lent: Object.values(lent).filter((x) => x[1] > now()).length });
  }
  if (request.method !== "PUT") return say(405, { error: "GET or PUT" });
  const raw = await bodyOf(request, MOST_BYTES * (service ? 4 : 1));
  if (raw === null) return say(413, { error: "too long" });
  let b; try { b = JSON.parse(raw); } catch (_) { return say(400, { error: "invalid json" }); }
  if (!b || typeof b !== "object") return say(400, { error: "send one thing to do" });

  if (b.packet || b.taken) {
    if (!service) return say(403, { error: "for our own service" });
    if (b.packet) {
      const p = b.packet;
      if (!Array.isArray(p.units) || !p.units.every((u) => u && UNIT.test(u.u) && typeof u.prompt === "string")) return say(400, { error: "invalid packet" });
      const here = new Set(p.units.map((u) => u.u)), lent = await read(env, K.lent, {}), t = now();
      for (const u of Object.keys(lent)) if (!here.has(u) || lent[u][1] < t) delete lent[u];
      await put(env, K.packet, { id: str(p.id, 60), made: t, auto: p.auto === true, version: learned(p.version), units: p.units }); await put(env, K.lent, lent);
      return say(200, { ok: true, units: p.units.length });
    }
    const mine = (Array.isArray(b.taken) ? b.taken : []).filter((k) => typeof k === "string" && k.startsWith(K.ans)).slice(0, 500);
    await Promise.all(mine.map((k) => env.USER_DATA.delete(k)));
    return say(200, { ok: true, taken: mine.length });
  }

  const test = TEST.test(String(b.pc));
  if (service !== test || !PC.test(String(b.pc))) return say(400, { error: "send one thing to do" });
  const t = now(), pc = b.pc, c = b.computer && typeof b.computer === "object" ? b.computer : {};
  const answers = (Array.isArray(b.answers) ? b.answers : []).filter((a) => a && UNIT.test(a.u)).slice(0, 60).map((a) => ({ u: a.u, text: String(a.text || "").slice(0, 20000), tokens: whole(a.tokens, 1e5), ms: whole(a.ms, 1e8) }));
  if (answers.length) await put(env, K.ans + String(t).padStart(14, "0") + "-" + pc + "-" + String(dice()).slice(0, 8), { pc, name: str(c.name, 40), model: str(c.model, 30), sha256: str(c.sha256, 64), at: t, answers });
  if (!test) await put(env, K.pc + pc, { pc, name: str(c.name, 40) || "A computer", app: str(c.app, 20), on: c.on === true, stage: str(c.stage, 20), why: str(c.why, 20), cores: whole(c.cores, 512), gb: whole(c.gb, 4096), card: str(c.card, 60), cardGb: whole(c.cardGb, 512), speed: Math.min(9999, Math.max(0, +c.speed || 0)), today: whole(c.today, 1e7), total: whole(c.total, 1e9), seen: t }, { expirationTtl: KEEP_PC_MS / 1000 });

  const p = await read(env, K.packet, null); let auto = false, units = [];
  if (p) {
    if (p.auto && !test) { let first = await env.USER_DATA.get(K.first); if (!first) { await env.USER_DATA.put(K.first, pc); first = pc; } auto = first === pc; }      // his word started one computer; every other waits for its own switch
    const want = whole(b.want, MOST_WANT), drop = new Set((Array.isArray(b.drop) ? b.drop : []).slice(0, 500));
    if (want || drop.size || answers.length) {
      const lent = await read(env, K.lent, {});
      for (const u of drop) if (lent[u] && lent[u][0] === pc) delete lent[u];
      for (const a of answers) lent[a.u] = [pc, t + 400 * 86400000];                            // answered: not lent again; the record takes it off the list
      if (want) {
        const free = p.units.filter((u) => !(lent[u.u] && lent[u.u][1] > t));
        units = free.slice(0, want);
        for (const u of units) lent[u.u] = [pc, t + (test ? TEST_LEND_MS : LEND_MS)];
      }
      await put(env, K.lent, lent);
    }
  }
  return say(200, { units, auto, ...(p && p.version !== undefined ? { version: p.version } : {}), computers: await computers(env) });
}
