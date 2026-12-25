// audit 2026-09-08 Release A -- justhodl-data-proxy authorization/entitlement tests.
// Runs the REAL worker module in Node (>=22) with in-memory KV and stubbed
// Supabase/Stripe endpoints. No network. These are the audit's reproduced
// attacks (INST-01/02/04/05/06) asserted CLOSED, plus the legitimate paths.
const test = require("node:test");
// These tests are about what lies behind the sign-in door (tests/worker-door.test.js is about the door): it stands open here.
globalThis.__jhDoor = { at: Infinity, mode: 'off', epoch: 0 };
const assert = require("node:assert/strict");
const path = require("node:path");
const { pathToFileURL } = require("node:url");
const nodeCrypto = require("node:crypto");

const WORKER = path.join(__dirname, "..", "cloudflare", "workers", "justhodl-data-proxy", "src", "index.js");
const OWNER_STORE = "brain-930ffa48-60a1-4b11-8726-8848d1b827f9";
const OWNER_UID = "11111111-2222-4333-8444-555555555555";
const OTHER_UID = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee";
const ADMIN = "svc_token_for_tests_0123456789";

test('Calls public brief and proof preserve complete origin bytes for digest binding',async()=>{
  const {env}=fresh(),w=await worker(),calls=[];
  const raw=new TextEncoder().encode(' {"number":1.0,"text":"☃ \\u2603","false":false,"null":null}\n');
  globalThis.caches={default:{async match(){return null;},async put(){}}};
  globalThis.fetch=async(url,options)=>{calls.push({url:String(url),options});return new Response(raw,{headers:{'Content-Type':'application/json'}});};
  for(const key of ['data/ai-brief-public.json','data/calls-research-proofs/'+'a'.repeat(64)+'.json']){
    const response=await w.fetch(req('/'+key),env,{waitUntil(){}});
    assert.equal(response.status,200);assert.deepEqual(new Uint8Array(await response.arrayBuffer()),raw);
    assert.ok(calls.at(-1).url.endsWith('/'+key));
  }
  assert.equal(calls.length,2,'Only the two mocked origin reads');
});

function kvStore(seed) {
  const m = new Map(Object.entries(seed || {}));
  return {
    _m: m,
    async get(k, options) {
      if (!m.has(k)) return null;
      return options?.type === 'arrayBuffer' ? new TextEncoder().encode(m.get(k)).buffer : m.get(k);
    },
    async put(k, v) { m.set(k, String(v)); },
    async delete(k) { m.delete(k); },
    async list(opts) {
      const prefix = (opts && opts.prefix) || "";
      const keys = [...m.keys()].filter(k => k.startsWith(prefix)).sort().map(name => ({ name }));
      return { keys, list_complete: true, cursor: undefined };
    },
  };
}

// Supabase + Stripe stub. `state` lets each test script the responses and inspect calls.
function installFetch(state) {
  globalThis.fetch = async (input, init) => {
    const url = typeof input === "string" ? input : input.url;
    const method = (init && init.method) || "GET";
    state.calls.push({ url, method, headers: (init && init.headers) || {}, body: init && init.body });
    if (url.endsWith("/auth/v1/user")) {
      const tok = String((init.headers || {}).Authorization || "").replace("Bearer ", "");
      const u = state.tokens[tok];
      return new Response(JSON.stringify(u || { error: "bad token" }), { status: u ? 200 : 401 });
    }
    if (url.includes("/auth/v1/admin/users/")) {
      const id = url.split("/auth/v1/admin/users/")[1];
      return new Response(JSON.stringify(state.accounts.has(id) ? { id } : { message: "not found" }), { status: state.accounts.has(id) ? 200 : 404 });
    }
    if (url.includes("/auth/v1/admin/users")) {
      return new Response(JSON.stringify({ users: [...state.accounts].map(id => ({ id, email: id === OWNER_UID ? "raafouis@gmail.com" : "x@example.com" })) }), { status: 200 });
    }
    if (url.includes("/rest/v1/profiles") && method === "GET") {
      const uid = new URL(url).searchParams.get('id').slice(3);
      return Response.json(state.noProfile ? [] : [{id: uid, stripe_customer_id: state.profileCustomer || (uid === OWNER_UID ? 'cus_owner' : 'cus_1'), plan:state.profilePlan||'free'}]);
    }
    if (url.includes("/rest/v1/profiles")) {
      state.profileWrites.push(JSON.parse(init.body));
      state.profileWriteStarted?.();
      if(state.profileBarrier)await state.profileBarrier;
      return new Response("", { status: state.profileStatus || 201 });
    }
    if (url === 'https://api.stripe.com/v1/billing_portal/sessions') return Response.json({url:'https://billing.stripe.com/session-fixture'});
    if (url.startsWith("https://api.stripe.com/v1/checkout/sessions") && method === "POST") {
      state.stripeForm = new URLSearchParams(init.body);
      return new Response(JSON.stringify({ id: "cs_test_1", url: "https://checkout.stripe.com/x" }), { status: 200 });
    }
    if (url.startsWith("https://api.stripe.com/v1/subscriptions?")) {
      if(state.stripeFailure)return new Response('{}',{status:503});
      const customer=new URL(url).searchParams.get('customer');
      const data=state.subscriptions || (state.subscription?[state.subscription]:[]);
      return Response.json({data:data.map(s=>({...s,customer:s.customer||customer})),has_more:false});
    }
    if (url === 'https://api.stripe.com/v1/customers') return Response.json({id:'cus_new'});
    if (url.startsWith('https://api.stripe.com/v1/customers/')) { const id=url.split('/').at(-1);return Response.json({id,metadata:state.customerMetadata===undefined?{user_id:id==='cus_owner'?OWNER_UID:OTHER_UID}:state.customerMetadata}); }
    if (url.startsWith("https://api.stripe.com/v1/subscriptions/")) {
      return new Response(JSON.stringify(state.subscription || { error: "none" }), { status: state.subscription ? 200 : 404 });
    }
    if (url.includes("/line_items")) {
      return new Response(JSON.stringify(state.lineItems || { data: [] }), { status: 200 });
    }
    throw new Error("unexpected fetch in test: " + url);
  };
}

function baseEnv(kv) {
  return {
    USER_DATA: kv,
    SUPABASE_URL: "https://sb.test",
    SUPABASE_SERVICE_KEY: "service-role-key",
    ADMIN_TOKEN: ADMIN,
    OWNER_EMAILS: "raafouis@gmail.com",
    BRAIN_OWNER_STORE: OWNER_STORE,
    PRICE_PLAN_MAP: JSON.stringify({ price_pro_123: "pro" }),
    STRIPE_SECRET: "sk_test_x",
    STRIPE_WEBHOOK_SECRET: "whsec_test",
  };
}

async function worker() { return (await import(pathToFileURL(WORKER).href)).default; }

test('short-interest mutable head bypasses stale caches for GET, HEAD and ranges',async()=>{
 const {env}=fresh(),w=await worker(),calls=[];
 globalThis.caches={default:{async match(){throw Error('mutable positions must bypass cache')},async put(){throw Error('mutable positions cannot be cached')}}};
 globalThis.fetch=async(url,opts)=>{calls.push({url:String(url),opts});return new Response(opts.method==='HEAD'?null:'{}');};
 for(const method of ['GET','HEAD'])for(const range of [null,'bytes=0-99']){
  const result=await w.fetch(req('/data/short-interest.json',{method,headers:range?{Range:range}:{}}),env,{waitUntil(){}});
  assert.equal(result.status,200);assert.equal(result.headers.get('Cache-Control'),'no-store');assert.equal(calls.at(-1).opts.cache,'no-store');assert.equal(calls.at(-1).opts.cf,undefined);
  if(range)assert.equal(calls.at(-1).opts.headers.Range,range);
 }
});
test('publication proofs and exact reads bypass cached versions; missing public objects are never negative-cached',async()=>{
  const {env}=fresh(); const w=await worker(); let calls=[];
  globalThis.caches={default:{async match(){throw Error('stale publication cache read')},async put(){throw Error('publication cache write')}}};
  globalThis.fetch=async(url,opts)=>{
    if(opts.cache==='no-store' && (opts.cf?.cacheTtl!==undefined || opts.cf?.cacheTtlByStatus!==undefined))
      throw new TypeError('CacheTtl: 0, is not compatible with cache: no-store header.');
    calls.push({url:String(url),opts});return Response.json({commit:'newly-published'});
  };
  for(const key of ['data/daily-research-verification.json','data/ops/releases/justhodl-daily-report-v3.json',
      'data/liquidity-flow.json','liquidity-flow.json',
      'data/term-premium.json','term-premium.json',
      'data/bond-vol.json','bond-vol.json','data/signal-board.json','signal-board.json',
      'data/fifx-vol.json','fifx-vol.json','data/fifx-vol-history.json','fifx-vol-history.json',
      'data/liquidity-pulse.json','liquidity-pulse.json',
      'data/share-flows.json','share-flows.json',
      'data/eurodollar-plumbing.json','eurodollar-plumbing.json','data/funding-research-verification.json',
      'data/yen-carry.json','yen-carry.json','data/yen-research-verification.json',
      'data/carry-surface.json','carry-surface.json','data/carry-research-verification.json',
      'data/capital-inflows.json','capital-inflows.json','data/tic-research-verification.json',
      'data/foreign-flows.json','foreign-flows.json','data/tic-flows.json','tic-flows.json','data/foreign-research-verification.json','data/official-pulse.json','official-pulse.json','data/official-research-verification.json',
      'data/etf-true-flows.json','etf-true-flows.json','data/etf-research-verification.json',
      'data/global-flow-desk.json','global-flow-desk.json','data/flow-desk-research-verification.json',
      'data/capital-flow.json','capital-flow.json','data/capital-research-verification.json',
      'data/deep-value-overlap.json','data/equity-confluence.json','data/best-setups.json','data/industry-rotation.json','data/engine-conflicts.json','data/narrative-vs-tape.json',
      'data/holdings-research.json','holdings-research.json','data/holdings-research-verification.json',
      'data/13f-positions.json','13f-positions.json','data/13f-flows-by-ticker.json','13f-flows-by-ticker.json','data/13f-by-ticker.json','13f-by-ticker.json','data/13f-desk.json','13f-desk.json','data/holdings-canonical-verification.json',
      'data/compound-signals.json','compound-signals.json','data/attention-confluence.json','attention-confluence.json','data/flow-confluence.json','flow-confluence.json','data/master-ranker.json','master-ranker.json','data/holdings-derived-consumer-verification.json', 'data/smart-money-clusters.json','smart-money-clusters.json','data/holdings-overlap-verification.json',
      'data/liquidity-reversal.json','data/credit-composite.json','data/settlement-fails.json','data/nyfed-primary-dealer.json','data/primary-dealers.json',
      'data/report.json','data/report-measurements.json','data/khalid-adaptive.json','data/risk-regime.json','risk-regime.json','data/jsi.json','jsi.json','data/jsi-history.json','data/jsi-calibration.json',
      'data/ciss-stress.json','data/ciss-ai.json','data/sovereign-stress.json','data/euro-fragmentation.json',
      'data/risk-radar.json','data/global-stress.json','data/regime-composite.json','data/liquidity-credit-engine.json','data/risk-gate.json',
      'data/quantum-desk.json','data/quantum-desk-history.json','data/liquidity-inflection.json','data/liquidity-inflection-decisive-call.json','data/global-liquidity.json','data/global-liquidity-history.json','data/cb-injection.json','data/alpha-compass.json','data/alpha-brief.json','data/alpha-brief.md','data/hot-money.json','data/hot-money-research/ledger.json','data/providers/twse/bfi82u-foreign.json','data/providers/tpex/insti-foreign.json','data/vintage/_index.json','data/vintage/WTREGEN.json','data/vintage/RRPONTSYD.json','data/some-current.json?exact=1']){
    const r=await w.fetch(req('/'+key),env,{waitUntil(){}});
    assert.equal((await r.json()).commit,'newly-published');assert.equal(r.headers.get('Cache-Control'),'no-store');
    assert.equal(calls.at(-1).opts.cache,'no-store');assert.equal(calls.at(-1).opts.cf,undefined);
  }
  const ranged=await w.fetch(new Request('https://justhodl.ai/data/report.json?exact=1',{headers:{Range:'bytes=0-127'}}),env,{waitUntil(){}});
  assert.equal(ranged.status,200);assert.equal(calls.at(-1).opts.headers.Range,'bytes=0-127');
  assert.equal(calls.at(-1).opts.cache,'no-store');assert.equal(calls.at(-1).opts.cf,undefined);
  globalThis.caches.default.match=async()=>null;
  globalThis.fetch=async(url,opts)=>{calls.push({url:String(url),opts});return new Response('',{status:403})};
  const r=await w.fetch(req('/data/daily-future-packet.json'),env,{waitUntil(){}});
  assert.equal(r.status,403);assert.equal(r.headers.get('Cache-Control'),'no-store');
  assert.equal(calls.at(-1).opts.cf.cacheTtlByStatus['300-599'],-1);
  assert.equal(calls.at(-1).opts.cf.cacheTtlByStatus['200-299'],3600,'successful immutable/daily resources retain their cache policy');
});

test('research brief root and data alias read the same object without stale cache or exact-read substitution', async()=>{
  const {env}=fresh(); const w=await worker(); const calls=[];
  globalThis.caches={default:{async match(){throw Error('brief must bypass prior cache')},async put(){throw Error('brief must not be cached')}}};
  globalThis.fetch=async(url,options)=>{calls.push({url:String(url),options});return Response.json({contract:'research-intelligence.v1',call:null},{headers:{ETag:'test-version'}})};
  for(const host of ['justhodl.ai','www.justhodl.ai']) for(const path of ['/intelligence-report.json','/data/intelligence-report.json']){
    const r=await w.fetch(new Request('https://'+host+path),env,{waitUntil(){}});
    assert.equal(r.status,200); assert.equal((await r.json()).contract,'research-intelligence.v1');
    assert.equal(r.headers.get('X-JH-Artifact-Key'),'intelligence-report.json');
    assert.equal(r.headers.get('Cache-Control'),'no-store');
    assert.ok(calls.at(-1).url.endsWith('/intelligence-report.json'));
    assert.ok(!calls.at(-1).url.endsWith('/data/intelligence-report.json'));
    assert.equal(calls.at(-1).options.cache,'no-store');assert.equal(calls.at(-1).options.cf,undefined);
  }
  globalThis.caches.default.match=async()=>null;
  globalThis.fetch=async(url,options)=>{calls.push({url:String(url),options});return new Response('',{status:403})};
  let r=await w.fetch(new Request('https://justhodl.ai/data/intelligence-report.json?exact=1'),env,{waitUntil(){}});
  assert.equal(r.status,403); assert.ok(calls.at(-1).url.endsWith('/data/intelligence-report.json'));
  const n=calls.length;
  r=await w.fetch(new Request('https://justhodl.ai/intelligence-report.json'),env,{waitUntil(){}});
  assert.equal(r.status,403); assert.equal(calls.length,n+1,'must not substitute a different data/ object on failure');
  assert.equal((await w.fetch(new Request('https://justhodl.ai/intelligence-report.json',{method:'POST',body:'{}'}),env,{})).status,405);
  assert.equal(calls.length,n+1);
});

test('CISS public alias follows the canonical warehouse while exact reads preserve the archived object identity',async()=>{
  const {env}=fresh(),w=await worker(),calls=[];
  globalThis.caches={default:{async match(){throw Error('old alias cache must not be read')},async put(){throw Error('alias publication must not be cached')}}};
  globalThis.fetch=async(url,opts)=>{calls.push({url:String(url),opts});return Response.json({source:String(url)});};
  for(const exact of [false,true]){
    const r=await w.fetch(req('/data/ciss.json'+(exact?'?exact=1':'')),env,{waitUntil(){}});
    const key=exact?'data/ciss.json':'data/ciss-stress.json';
    assert.equal(r.status,200);assert.equal(r.headers.get('X-JH-Artifact-Key'),key);
    assert.ok(calls.at(-1).url.endsWith('/'+key));assert.equal(calls.at(-1).opts.cache,'no-store');
  }
});

function req(pathq, opts) {
  opts = opts || {};
  return new Request("https://justhodl-data-proxy.raafouis.workers.dev" + pathq, {
    method: opts.method || "GET", headers: opts.headers || {}, body: opts.body,
  });
}

function fresh(seed) {
  const state = { calls: [], tokens: { owner_tok_000000000000: { id: OWNER_UID, email: "raafouis@gmail.com" }, other_tok_000000000000: { id: OTHER_UID, email: "someone@example.com" } },
                  accounts: new Set([OWNER_UID, OTHER_UID]), profileWrites: [], profileStatus: 201 };
  installFetch(state);
  globalThis.__jhTokCache = new Map();
  const kv = kvStore(seed);
  const env=baseEnv(kv), objects=new Map();
  env.WORKSPACE_COORDINATOR={idFromName(n){return n},get(name){return {async fetch(request){
    if(!objects.has(name)){
      const data=new Map();const storage={async get(k){return data.has(k)?structuredClone(data.get(k)):undefined},async put(k,v){data.set(k,structuredClone(v))},async delete(k){data.delete(k)},async transaction(fn){return fn(storage)}};
      const object={instance:null,data,storage};objects.set(name,object);
      object.ready=import(pathToFileURL(WORKER).href).then(({WorkspaceCoordinator})=>{object.instance=new WorkspaceCoordinator({storage},env)});
    }
    await objects.get(name).ready;
    state.coordinatorRequestStarted?.(name);
    return objects.get(name).instance.fetch(request);
  }}}};
  return { state, kv, env, objects };
}

// ── INST-01: Brain / Journal / debug / purge ───────────────────────────────

test("INST-01: anonymous Brain and Journal reads/writes are refused (401), including the legacy fixed owner store id", async () => {
  const { kv, env } = fresh({ ["bcache:" + OWNER_STORE]: JSON.stringify([{ id: "n1", text: "private note about my portfolio" }]) });
  const w = await worker();
  for (const p of ["/brain?uid=" + OWNER_STORE, "/brain?uid=" + OWNER_UID, "/journal?uid=" + OWNER_UID, "/journal"]) {
    const g = await w.fetch(req(p), env, {});
    assert.equal(g.status, 401, "GET " + p);
    const pu = await w.fetch(req(p, { method: "PUT", body: JSON.stringify({ note: { id: "evil", text: "x".repeat(40) } }) }), env, {});
    assert.equal(pu.status, 401, "PUT " + p);
  }
  assert.ok(!kv._m.has("bnote:" + OWNER_STORE + ":evil"), "no write landed");
});

test("INST-01: /brain-debug and /brain-purge are role-gated; the retired literal token grants nothing", async () => {
  const { env } = fresh({ ["bidx:" + OWNER_STORE]: "[]" });
  const w = await worker();
  assert.equal((await w.fetch(req("/brain-debug"), env, {})).status, 401);
  assert.equal((await w.fetch(req("/brain-purge?uid=" + OWNER_STORE + "&token=jhpurge_9f48_2026"), env, {})).status, 401);
  assert.equal((await w.fetch(req("/brain?uid=" + OWNER_STORE + "&build=1&token=jhpurge_9f48_2026"), env, {})).status, 401);
  // a verified NON-owner user is forbidden from maintenance, not merely unauthenticated
  const r = await w.fetch(req("/brain-debug", { headers: { Authorization: "Bearer other_tok_000000000000" } }), env, {});
  assert.equal(r.status, 403);
});

test("INST-01: the verified owner reads and writes the legacy owner store regardless of ?uid=", async () => {
  const { kv, env } = fresh({ ["bcache:" + OWNER_STORE]: JSON.stringify([{ id: "n1", text: "private note about my portfolio" }]), ["bidx:" + OWNER_STORE]: JSON.stringify(["n1"]) });
  const w = await worker();
  const H = { Authorization: "Bearer owner_tok_000000000000" };
  const g = await w.fetch(req("/brain?uid=someone-elses-uid-000000", { headers: H }), env, {});
  assert.equal(g.status, 200);
  const d = await g.json();
  assert.equal(d.scope, "owner"); assert.equal(d.store, OWNER_STORE); assert.equal(d.notes.length, 1);
  const note = { id: "n2", text: "The long-term rule is to buy confirmed weekly double bottoms only after the war room clears risk." };
  const pu = await w.fetch(req("/brain", { method: "PUT", headers: H, body: JSON.stringify({ note }) }), env, {});
  assert.equal(pu.status, 200);
  assert.ok(kv._m.has("bnote:" + OWNER_STORE + ":n2"), "note landed in the owner store");
  // debug + purge now work for the owner without any query token
  assert.equal((await w.fetch(req("/brain-debug", { headers: H }), env, {})).status, 200);
});

test("INST-01: a verified non-owner user is scoped to their own uid store and cannot reach the owner's", async () => {
  const { kv, env } = fresh({ ["bcache:" + OWNER_STORE]: JSON.stringify([{ id: "n1", text: "owner secret" }]) });
  const w = await worker();
  const H = { Authorization: "Bearer other_tok_000000000000" };
  const g = await w.fetch(req("/brain?uid=" + OWNER_STORE, { headers: H }), env, {});
  assert.equal(g.status, 200);
  const d = await g.json();
  assert.equal(d.store, OTHER_UID); assert.equal(d.scope, "user"); assert.equal(d.notes.length, 0);
  const note = { id: "u1", text: "A perfectly ordinary personal note that is long enough to pass the junk guard." };
  await w.fetch(req("/brain?uid=" + OWNER_STORE, { method: "PUT", headers: H, body: JSON.stringify({ note }) }), env, {});
  assert.ok(kv._m.has("bnote:" + OTHER_UID + ":u1"));
  assert.ok(!kv._m.has("bnote:" + OWNER_STORE + ":u1"), "owner store untouched");
  // journal: same scoping, no PIN, no uid override
  const pj = await w.fetch(req("/journal?uid=" + OWNER_UID, { method: "PUT", headers: H, body: JSON.stringify({ baseRevision:0, entries: [{ id: "j1",ticker:"SPY",direction:"watch",thesis:"Synthetic decision",horizon_days:30,entry_price:null }] }) }), env, {});
  assert.equal(pj.status, 200);
  const ownJournal=await w.fetch(req('/journal',{headers:H}),env,{});
  assert.equal((await ownJournal.json()).entries.length,1);
  assert.ok(!kv._m.has("journal:" + OWNER_UID));
});

test("INST-01: service role (X-JH-Service-Token) may select a store explicitly; a wrong token is anonymous", async () => {
  const { env } = fresh({ ["bcache:" + OWNER_STORE]: JSON.stringify([{ id: "n1", text: "owner note" }]) });
  const w = await worker();
  const ok = await w.fetch(req("/brain?uid=" + OWNER_STORE, { headers: { "X-JH-Service-Token": ADMIN } }), env, {});
  assert.equal(ok.status, 200); assert.equal((await ok.json()).scope, "service");
  const bad = await w.fetch(req("/brain?uid=" + OWNER_STORE, { headers: { "X-JH-Service-Token": "svc_token_for_tests_0123456780" } }), env, {});
  assert.equal(bad.status, 401);
  const noTok = await w.fetch(req("/brain?uid=" + OWNER_STORE, { headers: { "X-JH-Service-Token": ADMIN } }), Object.assign({}, env, { ADMIN_TOKEN: "" }), {});
  assert.equal(noTok.status, 401, "unset ADMIN_TOKEN never matches");
});

test("INST-01: the owner's legacy 'khalid' journal is merged into the owner's uid store once", async () => {
  const { kv, env } = fresh({ "journal:khalid": JSON.stringify({ entries: [{ id: "old1" }, { id: "old2" }] }), ["journal:" + OWNER_UID]: JSON.stringify({ entries: [{ id: "old2" }, { id: "new1" }] }) });
  const w = await worker();
  const r = await w.fetch(req("/journal", { headers: { Authorization: "Bearer owner_tok_000000000000" } }), env, {});
  const d = await r.json();
  assert.deepEqual(d.entries.map(e => e.id).sort(), ["new1", "old1", "old2"]);
  assert.ok(kv._m.has("journal:khalid"), "legacy source preserved after durable migration");
  assert.equal(d.revision,0);assert.ok(d.entries.every(e=>e.locked));
});

// ── INST-02: userdata namespace ────────────────────────────────────────────

test("INST-02: an anonymous /userdata read never falls back to the authenticated u:<uid> namespace", async () => {
  const { env } = fresh({ ["u:" + OWNER_UID]: JSON.stringify({ favorites: ["NVDA", "TSM"] }), ["anon:dev-guest-1234"]: JSON.stringify({ favorites: ["SPY"] }) });
  const w = await worker();
  const leak = await w.fetch(req("/userdata/" + OWNER_UID), env, {});
  assert.equal(leak.status, 200);
  assert.deepEqual(await leak.json(), { empty: true });
  const guest = await w.fetch(req("/userdata/dev-guest-1234"), env, {});
  assert.deepEqual(await guest.json(), { favorites: ["SPY"] });
  const own = await w.fetch(req("/userdata/self", { headers: { Authorization: "Bearer owner_tok_000000000000" } }), env, {});
  assert.deepEqual(await own.json(), { favorites: ["NVDA", "TSM"] });
  const bad = await w.fetch(req("/userdata/" + OWNER_UID, { headers: { Authorization: "Bearer not_a_real_token_00000" } }), env, {});
  assert.equal(bad.status, 401);
});

test("INST-02: /admin/userdata-migrate moves only non-account legacy blobs and only for the service role", async () => {
  const { kv, env } = fresh({ ["u:" + OWNER_UID]: "{\"a\":1}", "u:legacy-guest-9999": "{\"b\":2}" });
  const w = await worker();
  assert.equal((await w.fetch(req("/admin/userdata-migrate", { method: "POST" }), env, {})).status, 401);
  const r = await w.fetch(req("/admin/userdata-migrate", { method: "POST", headers: { "X-JH-Service-Token": ADMIN } }), env, {});
  const d = await r.json();
  assert.equal(d.accounts, 1); assert.equal(d.migrated, 1);
  assert.equal(kv._m.get("anon:legacy-guest-9999"), "{\"b\":2}");
  assert.ok(!kv._m.has("anon:" + OWNER_UID), "real account blob never copied to the anonymous namespace");
});

// ── INST-04: checkout ──────────────────────────────────────────────────────

test("INST-04: checkout requires a verified user, an allowlisted price, and pins the return host", async () => {
  const { state, env } = fresh();
  const w = await worker();
  const anon = await w.fetch(req("/create-checkout", { method: "POST", body: JSON.stringify({ priceId: "price_pro_123", userId: OWNER_UID, plan: "enterprise" }) }), env, {});
  assert.equal(anon.status, 401);
  const H = { Authorization: "Bearer other_tok_000000000000" };
  const unknown = await w.fetch(req("/create-checkout", { method: "POST", headers: H, body: JSON.stringify({ priceId: "price_cheap_999", plan: "enterprise" }) }), env, {});
  assert.equal(unknown.status, 400);
  const ok = await w.fetch(req("/create-checkout", { method: "POST", headers: H, body: JSON.stringify({ priceId: "price_pro_123", plan: "enterprise", userId: OWNER_UID, email: "victim@x.com", returnUrl: "https://evil.example" }) }), env, {});
  assert.equal(ok.status, 200);
  const f = state.stripeForm;
  assert.equal(f.get("client_reference_id"), OTHER_UID, "buyer is the verified caller, not the body userId");
  assert.equal(f.get("metadata[user_id]"), OTHER_UID);
  assert.equal(f.get("metadata[plan]"), "pro", "plan comes from the server price map, not the body");
  assert.equal(f.get("customer"), "cus_1", "checkout uses the verified buyer customer binding");
  assert.ok(f.get("success_url").startsWith("https://justhodl.ai/"), "return host pinned: " + f.get("success_url"));
});

// ── INST-05: webhook ───────────────────────────────────────────────────────

function signed(payload, secret) {
  const t = Math.floor(Date.now() / 1000);
  const v1 = nodeCrypto.createHmac("sha256", secret).update(`${t}.${payload}`).digest("hex");
  return `t=${t},v1=${v1}`;
}

test("INST-05: failed profile persistence is retryable and no edge entitlement is cached", async () => {
  const { state, kv, env } = fresh();
  state.profileStatus = 503;
  state.subscription = { id: "sub_1", status: "active", items: { data: [{ price: { id: "price_pro_123" } }] } };
  const w = await worker();
  const payload = JSON.stringify({ id: "evt_1", type: "customer.subscription.updated", data: { object: { id: "sub_1", status: "active", customer:"cus_1", metadata: { user_id: OTHER_UID }, items: { data: [{ price: { id: "price_pro_123" } }] } } } });
  const r = await w.fetch(req("/stripe-webhook", { method: "POST", headers: { "stripe-signature": signed(payload, "whsec_test") }, body: payload }), env, {});
  assert.equal(r.status, 503);
  assert.ok(!kv._m.has("plan:" + OTHER_UID), "no plan cached after a failed durable write");
  assert.ok(!kv._m.has("stripe-evt:evt_1"), "event not marked processed");
});

test('private artifact aliases reject anonymous and unrelated users before consulting cache', async () => {
  const {env,kv}=fresh({'private-artifact:brain':JSON.stringify({notes:[{id:'fixture',text:'synthetic private text'}]})});
  const w=await worker();let cacheReads=0;
  globalThis.caches={default:{async match(){cacheReads++;throw new Error('private route consulted cache')}}};
  for(const p of ['/brain.json','/data/brain.json','/brain-history.json','/data/brain-history.json','/data/brain-constitution.json','/brain-constitution.json','/data/journal-graded.json','/private-artifact?kind=brain','/private-artifact?kind=brain-constitution']){
    assert.equal((await w.fetch(req(p),env,{})).status,401,p);
    assert.equal((await w.fetch(req(p,{headers:{Authorization:'Bearer other_tok_000000000000'}}),env,{})).status,403,p);
  }
  assert.equal(cacheReads,0);
  const r=await w.fetch(req('/data/brain.json',{headers:{Authorization:'Bearer owner_tok_000000000000'}}),env,{});
  assert.equal(r.status,200);assert.equal((await r.json()).notes.length,1);assert.match(r.headers.get('Cache-Control'),/no-store/);
  const denied=await w.fetch(req('/private-artifact?kind=brain',{method:'PUT',headers:{Authorization:'Bearer owner_tok_000000000000'},body:'{}'}),env,{});
  assert.equal(denied.status,403);
  const published=await w.fetch(req('/private-artifact?kind=brain-history',{method:'PUT',headers:{'X-JH-Service-Token':ADMIN},body:'{"history":[]}'}),env,{});
  assert.equal(published.status,200);assert.ok(kv._m.has('private-artifact:brain-history'));
});

test('Journal decisions survive delete/edit attempts, concurrent writes and durable object restart; corrections append', async () => {
  const {env,objects}=fresh();const w=await worker(),headers={Authorization:'Bearer other_tok_000000000000'};
  const entry=id=>({id,ticker:'SPY',direction:'watch',thesis:'Synthetic decision',horizon_days:30,entry_price:null,created:1});
  const write=body=>w.fetch(req('/journal',{method:'PUT',headers,body:JSON.stringify(body)}),env,{});
  let r=await write({entries:[entry('first')],baseRevision:0});assert.equal(r.status,200);let d=await r.json();
  assert.equal(d.revision,1);assert.notEqual(d.entries[0].created,1);assert.equal(d.entries[0]._server.actor_uid,OTHER_UID);
  assert.equal((await write({entries:[],baseRevision:1})).status,409);
  assert.equal((await write({entries:[{...d.entries[0],thesis:'retroactive revision'}],baseRevision:1})).status,409);
  const race=await Promise.all([write({entries:d.entries.concat(entry('second')),baseRevision:1}),write({entries:d.entries.concat(entry('third')),baseRevision:1})]);
  assert.deepEqual(race.map(x=>x.status).sort(),[200,409]);
  const obj=objects.get('journal:'+OTHER_UID);const {WorkspaceCoordinator}=await import(pathToFileURL(WORKER).href);obj.instance=new WorkspaceCoordinator({storage:obj.storage},env);
  d=await (await w.fetch(req('/journal',{headers}),env,{})).json();assert.equal(d.revision,2);assert.equal(d.entries.length,2);
  r=await write({entries:d.entries.concat({id:'correction',thesis:'A later clarification',correction_of:'first'}),baseRevision:2});
  assert.equal(r.status,200);d=await r.json();assert.equal(d.entries[0].thesis,'Synthetic decision');assert.equal(d.entries[2].entry_type,'correction');
  assert.ok(obj.data.has('journal:event:000000000003'));
});

test('snapshot mirror preserves complete publication bytes behind existing owner and service authorization', async () => {
  const {env,kv}=fresh(),w=await worker(),raw=' {"positions":[],"unknown":{"n":-0.0,"s":"literal π"},"watchlist":[]}\n';
  for(const headers of [{},{Authorization:'Bearer other_tok_000000000000'},{Authorization:'Bearer owner_tok_000000000000'}]){
    assert.ok([401,403].includes((await w.fetch(req('/private-artifact?kind=portfolio-snapshot',{method:'PUT',headers,body:raw}),env,{})).status));
    assert.equal(kv._m.has('private-artifact:portfolio-snapshot'),false);
  }
  const published=await w.fetch(req('/private-artifact?kind=portfolio-snapshot',{method:'PUT',headers:{'X-JH-Service-Token':ADMIN},body:raw}),env,{});
  assert.equal(published.status,200);assert.equal((await published.json()).protocol,'portfolio-snapshot-bytes.v1');assert.equal(kv._m.get('private-artifact:portfolio-snapshot'),raw);
  for(const route of ['/private-artifact?kind=portfolio-snapshot','/portfolio/snapshot.json']){
    assert.equal((await w.fetch(req(route),env,{})).status,401);
    const response=await w.fetch(req(route,{headers:{Authorization:'Bearer owner_tok_000000000000'}}),env,{});assert.equal(response.status,200);assert.equal(await response.text(),raw);
  }
});

function delivery(id='evt_residual',over={}){
  const payload=JSON.stringify({id,type:over.type||'customer.subscription.updated',data:{object:{id:'sub_historical',customer:'cus_1',status:'active',metadata:{user_id:OTHER_UID},items:{data:[{price:{id:'price_pro_123'}}]},...over.object}}});
  return req('/stripe-webhook',{method:'POST',headers:{'stripe-signature':signed(payload,'whsec_test')},body:payload});
}
test('billing does not consume historical status when Stripe is unavailable; later retry recovers', async()=>{
  const {env,state,kv,objects}=fresh();const w=await worker();state.stripeFailure=true;
  assert.equal((await w.fetch(delivery(),env,{})).status,503);assert.equal(state.profileWrites.length,0);assert.ok(!kv._m.has('plan:'+OTHER_UID));
  state.stripeFailure=false;state.subscription={id:'sub_current',status:'active',items:{data:[{price:{id:'price_pro_123'}}]}};
  assert.equal((await w.fetch(delivery(),env,{})).status,200);assert.equal(kv._m.get('plan:'+OTHER_UID),'pro');
  assert.ok(objects.get('billing:'+OTHER_UID).data.has('billing:event:evt_residual'));
});
test('billing duplicate deliveries are serialized across external awaits and durable restarts', {timeout:5000}, async()=>{
  const {env,state,objects}=fresh();const w=await worker();state.subscription={id:'sub_current',status:'active',items:{data:[{price:{id:'price_pro_123'}}]}};
  let release;state.profileBarrier=new Promise(resolve=>release=resolve);
  const profileStarted=new Promise(resolve=>state.profileWriteStarted=resolve);
  const first=w.fetch(delivery(),env,{});
  await profileStarted;
  assert.equal(state.profileWrites.length,1);
  const secondStarted=new Promise(resolve=>state.coordinatorRequestStarted=resolve);
  const second=w.fetch(delivery(),env,{});
  await secondStarted;
  await new Promise(setImmediate);assert.equal(state.profileWrites.length,1,'second delivery cannot overtake a pending external write');
  release();const pair=await Promise.all([first,second]);assert.deepEqual(pair.map(r=>r.status),[200,200]);assert.equal(state.profileWrites.length,1);
  const obj=objects.get('billing:'+OTHER_UID);const {WorkspaceCoordinator}=await import(pathToFileURL(WORKER).href);obj.instance=new WorkspaceCoordinator({storage:obj.storage},env);
  const r=await w.fetch(delivery(),env,{});assert.equal((await r.json()).duplicate,true);assert.equal(state.profileWrites.length,1);
});
test('old subscription deletion retains active replacement; cancellation of final active subscription removes plan', async()=>{
  const {env,state,kv}=fresh();const w=await worker();state.subscriptions=[{id:'sub_historical',status:'canceled',items:{data:[]}},{id:'sub_replacement',status:'active',items:{data:[{price:{id:'price_pro_123'}}]}}];
  assert.equal((await w.fetch(delivery('evt_delete',{type:'customer.subscription.deleted'}),env,{})).status,200);assert.equal(kv._m.get('plan:'+OTHER_UID),'pro');
  state.subscriptions[1].status='canceled';assert.equal((await w.fetch(delivery('evt_cancel'),env,{})).status,200);assert.equal(kv._m.get('plan:'+OTHER_UID),'free');
});
test('billing outbox survives persistence failure and retries current state; customer mismatch refuses writes', async()=>{
  const {env,state,objects,kv}=fresh();const w=await worker();state.subscription={id:'sub_current',status:'active',items:{data:[{price:{id:'price_pro_123'}}]}};state.profileStatus=503;
  assert.equal((await w.fetch(delivery(),env,{})).status,503);const obj=objects.get('billing:'+OTHER_UID);assert.ok(obj.data.has('billing:outbox'));assert.ok(!obj.data.has('billing:event:evt_residual'));
  state.subscription.status='canceled';state.profileStatus=201;assert.equal((await w.fetch(delivery(),env,{})).status,200);assert.equal(kv._m.get('plan:'+OTHER_UID),'free');assert.ok(!obj.data.has('billing:outbox'));
  const writes=state.profileWrites.length;assert.equal((await w.fetch(delivery('evt_wrong',{object:{customer:'cus_someone_else'}}),env,{})).status,503);assert.equal(state.profileWrites.length,writes);
});

test("INST-05: entitlement derives from the live subscription items via the price map; duplicates are idempotent; unmapped prices never change plan", async () => {
  const { state, kv, env } = fresh();
  state.subscription = { id: "sub_2", status: "active", items: { data: [{ price: { id: "price_pro_123" } }] } };
  const w = await worker();
  // client-supplied metadata says enterprise; the subscription item says pro
  const payload = JSON.stringify({ id: "evt_2", type: "customer.subscription.updated", data: { object: { id: "sub_2", status: "active", customer: "cus_1", metadata: { user_id: OTHER_UID, plan: "enterprise" }, items: { data: [{ price: { id: "price_pro_123" } }] } } } });
  const sig = signed(payload, "whsec_test");
  const r1 = await w.fetch(req("/stripe-webhook", { method: "POST", headers: { "stripe-signature": sig }, body: payload }), env, {});
  assert.equal(r1.status, 200);
  assert.equal(kv._m.get("plan:" + OTHER_UID), "pro");
  assert.equal(state.profileWrites.length, 1);
  const r2 = await w.fetch(req("/stripe-webhook", { method: "POST", headers: { "stripe-signature": sig }, body: payload }), env, {});
  assert.equal(r2.status, 200); assert.equal((await r2.json()).duplicate, true);
  assert.equal(state.profileWrites.length, 1, "duplicate event performed no second write");
  // unmapped price -> refuse to guess, 500, no plan change
  state.subscription = { id: "sub_3", status: "active", items: { data: [{ price: { id: "price_unknown_777" } }] } };
  const p3 = JSON.stringify({ id: "evt_3", type: "customer.subscription.updated", data: { object: { id: "sub_3", status: "active", customer:"cus_owner", metadata: { user_id: OWNER_UID, plan: "enterprise" }, items: { data: [{ price: { id: "price_unknown_777" } }] } } } });
  const r3 = await w.fetch(req("/stripe-webhook", { method: "POST", headers: { "stripe-signature": signed(p3, "whsec_test") }, body: p3 }), env, {});
  assert.equal(r3.status, 503);
  assert.ok(!kv._m.has("plan:" + OWNER_UID));
  assert.ok(!kv._m.has("plan:" + OWNER_UID), "unmapped price leaves prior entitlement unchanged");
  // a bad signature is still rejected
  const r4 = await w.fetch(req("/stripe-webhook", { method: "POST", headers: { "stripe-signature": "t=1,v1=00" }, body: payload }), env, {});
  assert.equal(r4.status, 400);
});

// ── INST-06: no literal secrets ────────────────────────────────────────────

test("INST-06: no maintenance literal or provider key literal remains in the worker sources", () => {
  const fs = require("node:fs");
  const files = [WORKER, path.join(__dirname, "..", "cloudflare", "workers", "justhodl-data-proxy", "wrangler.toml")];
  for (const f of files) {
    const s = fs.readFileSync(f, "utf8");
    assert.ok(!/jhpurge_/.test(s), "purge literal in " + f);
    assert.ok(!/POLYGON_KEY\s*(=|\|\|)\s*"[A-Za-z0-9_]{20,}"/.test(s), "polygon literal (assignment or fallback) in " + f);
    assert.ok(!/FRED_KEY\s*(=|\|\|)\s*"[0-9a-f]{32}"/.test(s), "fred literal (assignment or fallback) in " + f);
    assert.ok(!/(apiKey|api_key|apikey)=[A-Za-z0-9_]{24,}/.test(s), "hard-coded provider key in a URL in " + f);
    assert.ok(!/const \w*[Kk]ey\s*=\s*"[A-Za-z0-9_-]{24,}"/.test(s), "hard-coded key constant in " + f);
  }
});

test('durable entitlement routes ignore forged KV/profile tiers and require user/service identity',async()=>{
  const {env,state,objects}=fresh({['plan:'+OTHER_UID]:'enterprise'});state.profilePlan='enterprise';const w=await worker();
  const self=()=>w.fetch(req('/plan/self',{headers:{Authorization:'Bearer other_tok_000000000000'}}),env,{});
  assert.equal((await w.fetch(req('/plan/self'),env,{})).status,401);
  assert.equal((await w.fetch(req('/plan/service?uid='+OTHER_UID,{headers:{Authorization:'Bearer other_tok_000000000000'}}),env,{})).status,401);
  let r=await self();assert.equal(r.status,200);let p=await r.json();assert.equal(p.plan,'free');assert.equal(p.src,'durable_stripe_projection');assert.equal(p.version,1);assert.match(r.headers.get('Cache-Control'),/no-store/);
  state.subscription={id:'sub_current',status:'active',items:{data:[{price:{id:'price_pro_123'}}]}};
  const obj=objects.get('billing:'+OTHER_UID);obj.data.get('billing:projection').valid_until_ms=Date.now()-1;
  r=await w.fetch(req('/plan/service?uid='+OTHER_UID,{headers:{'X-JH-Service-Token':ADMIN}}),env,{});p=await r.json();assert.equal(p.plan,'pro');assert.equal(p.version,2);
  obj.data.get('billing:projection').valid_until_ms=Date.now()-1;state.stripeFailure=true;assert.equal((await self()).status,503,'expired authority never falls back to prior pro/forged enterprise');
});
test('a valid durable entitlement survives advisory mirror failure; late stale mirror cannot elevate cancellation',async()=>{
  const {env,state,kv}=fresh();const w=await worker();state.subscription={id:'sub_current',status:'active',items:{data:[{price:{id:'price_pro_123'}}]}};state.profileStatus=503;
  assert.equal((await w.fetch(delivery('evt_mirror_failure'),env,{})).status,503);
  const self=()=>w.fetch(req('/plan/self',{headers:{Authorization:'Bearer other_tok_000000000000'}}),env,{});
  let p=await (await self()).json();assert.equal(p.plan,'pro');assert.equal(p.version,1);
  state.subscription.status='canceled';state.profileStatus=201;assert.equal((await w.fetch(delivery('evt_cancellation'),env,{})).status,200);
  await kv.put('plan:'+OTHER_UID,'enterprise');state.profilePlan='enterprise';p=await (await self()).json();assert.equal(p.plan,'free');assert.equal(p.version,2);
});
test('existing subscribers migrate through current Stripe state; accounts without a customer start free',async()=>{
  let {env,state}=fresh();const w=await worker();state.subscription={id:'sub_existing',status:'active',items:{data:[{price:{id:'price_pro_123'}}]}};
  let r=await w.fetch(req('/plan/self',{headers:{Authorization:'Bearer other_tok_000000000000'}}),env,{});assert.equal((await r.json()).plan,'pro');
  ({env,state}=fresh());state.noProfile=true;r=await w.fetch(req('/plan/self',{headers:{Authorization:'Bearer other_tok_000000000000'}}),env,{});assert.equal((await r.json()).plan,'free');assert.equal(state.calls.filter(c=>c.url.startsWith('https://api.stripe.com')).length,0);
});
test('large legacy journal migrates losslessly in bounded durable chunks, including a service-first read',async()=>{
  const entries=Array.from({length:120},(_,i)=>({id:'legacy_'+i,thesis:'Synthetic '.repeat(2000)}));const raw=JSON.stringify({entries});assert.ok(raw.length>2000000);
  const {env,kv,objects}=fresh({'journal:khalid':raw,'owner:uids':JSON.stringify([OWNER_UID])});const w=await worker();
  const r=await w.fetch(req('/journal',{headers:{'X-JH-Service-Token':ADMIN}}),env,{});assert.equal(r.status,200);const d=await r.json();assert.equal(d.entries.length,120);assert.equal(d.entries[119].thesis,entries[119].thesis);assert.equal(d.revision,0);assert.equal(kv._m.get('journal:khalid'),raw);
  const obj=objects.get('journal:'+OWNER_UID);assert.ok(obj.data.has('journal:legacy:baseline'));for(const v of obj.data.values())assert.ok(Buffer.byteLength(JSON.stringify(v))<128000,'no oversized stored value');
});


test('legacy profile customer binding requires independent Stripe owner proof, including ambiguous-history rejection',async()=>{
  const w=await worker();const headers={Authorization:'Bearer other_tok_000000000000'};
  let {env,state,objects}=fresh();state.profileCustomer='cus_owner';state.subscription={id:'sub_owner',status:'active',items:{data:[{price:{id:'price_pro_123'}}]}};
  assert.equal((await w.fetch(req('/plan/self',{headers}),env,{})).status,503);assert.ok(!objects.get('billing:'+OTHER_UID).data.has('billing:customer'));
  ({env,state}=fresh());state.customerMetadata={};state.subscription={id:'sub_legacy',metadata:{user_id:OTHER_UID},status:'active',items:{data:[{price:{id:'price_pro_123'}}]}};
  let r=await w.fetch(req('/plan/self',{headers}),env,{});assert.equal(r.status,200);assert.equal((await r.json()).plan,'pro');
  ({env,state}=fresh());state.customerMetadata={};state.subscription={id:'sub_unknown',status:'active',items:{data:[{price:{id:'price_pro_123'}}]}};
  assert.equal((await w.fetch(req('/plan/self',{headers}),env,{})).status,503);
  ({env,state}=fresh());state.customerMetadata={};state.subscriptions=[{id:'sub_self',metadata:{user_id:OTHER_UID}},{id:'sub_other',metadata:{user_id:OWNER_UID}}];
  assert.equal((await w.fetch(req('/plan/self',{headers}),env,{})).status,503);
});

test('every private corpus and archive alias is blocked before stale cache, including encoded/range/version attempts',async()=>{
  const {env}=fresh();const w=await worker();let cacheReads=0;globalThis.caches={default:{async match(){cacheReads++;return Response.json({private:'stale'})}}};
  const keys=['brain.json','brain-history.json','journal-graded.json','my-brief.json','devils-advocate.json','notes-index.json','notes-themes.json','playbook-rules.json','tradingview-notes.json','tv-sources.json','_telegram-chat.json','_askdesk/old.json','search/index/provider-search-old.sqlite.gz','equity-research-history/SPY/old.json',
    'portfolio/snapshot.json','portfolio/risk.json','portfolio/sizing.json','portfolio/catalysts.json','portfolio/holdings.json','portfolio/pm-history.json','portfolio-manager-brief.json','history/_fleet-monitor-history.jsonl',
    'risk-sizer.json','risk/recommendations.json','pm-decision.json','pm-decision-history.json','behavior-mirror.json','ai-brief.json','ai-brief.md',
    'history/behavior-mirror-history.json','portfolio/sizing-alert-history.json','portfolio/catalyst-alert-history.json','portfolio/risk-alert-history.json',
    'audit-private/20260909-originals/fixture.json','backtest/ledger/latest.json','backtest/ledger/versions/fixture.json','ai-commentary/history/portfolio/old.json',
    'history/archive/feed/data/ai-brief.json/old.json','history/archive/feed/ai-brief.json/old.json','history/archive/feed/portfolio/snapshot.json/old.json',
    'user-watchlist.json','vol-regime-private.json','user-trades.json','user-trades-stats.json','history/archive/feed/data/user-trades.json/old.json'];
  for(const key of keys)for(const prefix of ['/','/data/'])for(const method of ['GET','HEAD']){
    const r=await w.fetch(req(prefix+key+'?versionId=old',{method,headers:{Range:'bytes=0-12'}}),env,{});assert.ok([401,403].includes(r.status),prefix+key);assert.match(r.headers.get('Cache-Control'),/no-store/);
  }
  assert.equal((await w.fetch(req('/data/%62rain.json'),env,{})).status,400);assert.equal(cacheReads,0);
});
test('all dedicated owner account engines publish and read through authenticated no-store mirrors',async()=>{
  const {env}=fresh();const w=await worker();const keys={
    'portfolio/snapshot.json':'portfolio-snapshot','portfolio/risk.json':'portfolio-risk','portfolio/sizing.json':'portfolio-sizing','portfolio/catalysts.json':'portfolio-catalysts',
    'data/risk-sizer.json':'risk-sizer','risk/recommendations.json':'risk-sizer','data/pm-decision.json':'pm-decision','data/pm-decision-history.json':'pm-decision-history',
    'data/behavior-mirror.json':'behavior-mirror','data/ai-brief.json':'ai-brief','data/portfolio-manager-brief.json':'portfolio-manager-brief',
    'data/user-watchlist.json':'user-watchlist','data/vol-regime-private.json':'vol-regime-private','data/user-trades.json':'personal-trades','data/user-trades-stats.json':'personal-trades-stats',
    'portfolio/catalyst-alert-history.json':'portfolio-catalyst-history','portfolio/risk-alert-history.json':'portfolio-risk-history',
    'portfolio/sizing-alert-history.json':'portfolio-sizing-history','data/history/behavior-mirror-history.json':'behavior-mirror-history'};
  globalThis.caches={default:{async match(){throw new Error('private cache read')},async put(){throw new Error('private cache write')}}};
  for(const [key,kind] of Object.entries(keys)){
    const doc={engine:kind,account_fixture:{positions:[{ticker:'SYNTHETIC',qty:3}],nav:100}};
    assert.equal((await w.fetch(req('/private-artifact?kind='+kind,{method:'PUT',headers:{'X-JH-Service-Token':ADMIN},body:JSON.stringify(doc)}),env,{})).status,200);
    for(const suffix of ['?versionId=old','']){
      assert.equal((await w.fetch(req('/'+key+suffix),env,{})).status,401);
      assert.equal((await w.fetch(req('/'+key+suffix,{headers:{Authorization:'Bearer other_tok_000000000000'}}),env,{})).status,403);
      const result=await w.fetch(req('/'+key+suffix,{headers:{Authorization:'Bearer owner_tok_000000000000'}}),env,{});
      assert.equal(result.status,200,key);assert.match(result.headers.get('Cache-Control'),/private, no-store/);assert.deepEqual(await result.json(),doc);
    }
    const head=await w.fetch(req('/'+key,{method:'HEAD',headers:{'X-JH-Service-Token':ADMIN}}),env,{});assert.equal(head.status,200);assert.equal(await head.text(),'');
  }
});
test('manual owner APIs authenticate all reads and mutations before fixed service forwarding',async()=>{
  const {env}=fresh();const w=await worker();const prior=globalThis.fetch,calls=[];
  globalThis.fetch=async(url,init)=>{
    if(String(url).includes('.lambda-url.')){calls.push({url,init});return Response.json({ok:true,watchlist:{version:1},trades:{version:1,trades:[]}});}
    return prior(url,init);
  };
  for(const endpoint of ['/owner-api/watchlist','/owner-api/trades'])for(const method of ['GET','POST']){
    const suffix=method==='POST'&&endpoint.endsWith('trades')?'/add':'';
    const body=method==='POST'?'{}':undefined;
    assert.equal((await w.fetch(req(endpoint+suffix,{method,body}),env,{})).status,401);
    assert.equal((await w.fetch(req(endpoint+suffix,{method,body,headers:{Authorization:'Bearer other_tok_000000000000'}}),env,{})).status,403);
  }
  assert.equal(calls.length,0);
  for(const endpoint of ['/owner-api/watchlist','/owner-api/watchlist/add','/owner-api/watchlist/remove','/owner-api/watchlist/replace','/owner-api/trades/add','/owner-api/trades/close','/owner-api/trades/update','/owner-api/trades/delete','/owner-api/trades/mtm']){
    const result=await w.fetch(req(endpoint,{method:'POST',body:'{"fixture":true}',headers:{Authorization:'Bearer owner_tok_000000000000','x-justhodl-token':'do-not-forward'}}),env,{});
    assert.equal(result.status,200,endpoint);assert.match(result.headers.get('Cache-Control'),/private, no-store/);
    const call=calls.at(-1);assert.equal(call.init.headers['X-JH-Service-Token'],ADMIN);assert.equal(call.init.headers.Authorization,undefined);assert.equal(call.init.headers['x-justhodl-token'],undefined);
    assert.equal(call.init.body,'{"fixture":true}');assert.equal(call.init.redirect,'manual');assert.equal(call.init.cache,'no-store');  // never followed; Cloudflare throws on 'error'
  }
  const answer=globalThis.fetch;globalThis.fetch=async(url,init)=>String(url).includes('.lambda-url.')?new Response(null,{status:302,headers:{Location:'https://elsewhere.test/'}}):answer(url,init);
  assert.equal((await w.fetch(req('/owner-api/trades',{headers:{'X-JH-Service-Token':ADMIN}}),env,{})).status,503);globalThis.fetch=answer;
  const before=calls.length;
  for(const endpoint of ['/owner-api/unknown','/owner-api/watchlist/delete','/owner-api/trades/replace'])assert.equal((await w.fetch(req(endpoint,{headers:{'X-JH-Service-Token':ADMIN}}),env,{})).status,404);
  assert.equal((await w.fetch(req('/owner-api/watchlist',{method:'POST',body:'x'.repeat(1000001),headers:{'X-JH-Service-Token':ADMIN}}),env,{})).status,413);assert.equal(calls.length,before);
  assert.equal((await w.fetch(req('/owner-api/trades',{headers:{'X-JH-Service-Token':ADMIN}}),env,{})).status,200);
});
test('sanitized public derivatives bypass old Worker and upstream cache generations',async()=>{
  const {env}=fresh();const w=await worker();let cacheReads=0,upstreamUrl,upstreamOptions;
  globalThis.caches={default:{async match(){cacheReads++;return Response.json({private:'stale'})},async put(){throw new Error('private-derived payload recached')}}};globalThis.fetch=async(url,opts)=>{upstreamUrl=String(url);upstreamOptions=opts;return Response.json({safe:true,public_history_review:"20260910.v1"})};
  for(const key of ['search/providers/tradingview-vault-live.json.gz','search/providers/tradingview_vault_live.json.gz','brain-compiler.json','wealth-plan-snapshot.json','tax-plan-snapshot.json','source-map.json','etf-flows/daily.json','macro/regime.json','etf-flows/history/2026-09-09.json','macro/history/2026-09-09.json']){
    const r=await w.fetch(req('/data/'+key),env,{waitUntil(){}});assert.equal(r.status,200);assert.equal(cacheReads,0);assert.ok(upstreamUrl.endsWith('?audit_privacy=20260909') || upstreamUrl.endsWith('?public_review=20260910.v1'));if(upstreamOptions.cache==='no-store')assert.equal(upstreamOptions.cf,undefined);else {assert.equal(upstreamOptions.cf.cacheTtl,0);assert.equal(upstreamOptions.cf.cacheEverything,false);}assert.equal(r.headers.get('Cache-Control'),'no-store');
  }
});
test('AI proxy forwards authoritative entitlement and private-artifact auth without caching or synthesizing tiers',async()=>{
  const ai=(await import(pathToFileURL(path.join(__dirname,'..','cloudflare/workers/justhodl-ai-proxy/src/index.js')).href)).default;const calls=[];
  globalThis.fetch=async(url,init)=>{calls.push({url,init});return Response.json({error:'verified user required'},{status:401})};
  for(const route of ['/plan/self','/private-artifact?kind=brain','/owner-api/watchlist','/owner-api/trades']){
    const r=await ai.fetch(new Request('https://api.justhodl.ai'+route,{headers:{Origin:'https://justhodl.ai',Authorization:'Bearer fixture'}}),{},{});assert.equal(r.status,401);assert.match(r.headers.get('Cache-Control'),/no-store/);assert.equal(calls.at(-1).init.headers.Authorization,'Bearer fixture');assert.ok(calls.at(-1).url.endsWith(route));
  }
});


test('billing portal uses the durable verified customer binding and refuses cross-account profile claims',async()=>{
  const w=await worker();const headers={Authorization:'Bearer other_tok_000000000000'};
  let {env,state}=fresh();assert.equal((await w.fetch(req('/billing-portal',{method:'POST',headers}),env,{})).status,200);
  assert.equal(new URLSearchParams(state.calls.find(c=>c.url.includes('/billing_portal/')).body).get('customer'),'cus_1');
  ({env,state}=fresh());state.profileCustomer='cus_owner';assert.equal((await w.fetch(req('/billing-portal',{method:'POST',headers}),env,{})).status,503);assert.ok(!state.calls.some(c=>c.url.includes('/billing_portal/')));
  ({env,state}=fresh());state.noProfile=true;assert.equal((await w.fetch(req('/billing-portal',{method:'POST',headers}),env,{})).status,404);
});
test('personal Ask route authorizes owner before forwarding the service token; unrelated accounts are denied',async()=>{
  const {env}=fresh();const w=await worker();const priorFetch=globalThis.fetch;let upstream=0;
  globalThis.fetch=async(url,init)=>{if(String(url).includes('.lambda-url.')){upstream++;assert.equal(init.headers['X-JH-Service-Token'],ADMIN);return Response.json({answer:'synthetic private answer'})}return priorFetch(url,init)};
  for(const headers of [{},{Authorization:'Bearer other_tok_000000000000'}])assert.ok([401,403].includes((await w.fetch(req('/ask',{method:'POST',headers,body:'{"q":"fixture?"}'}),env,{})).status));assert.equal(upstream,0);
  const r=await w.fetch(req('/ask',{method:'POST',headers:{Authorization:'Bearer owner_tok_000000000000'},body:'{"q":"fixture?"}'}),env,{});assert.equal(r.status,200);assert.equal(upstream,1);assert.match(r.headers.get('Cache-Control'),/no-store/);
});

test('TV owner mirrors require identity and never expose raw notes to anonymous or unrelated accounts', async()=>{
  const {env,kv}=fresh();const w=await worker();
  for (const kind of ['tradingview-notes','tv-sources']) {
    const body=JSON.stringify({fixture:'SYNTHETIC_PRIVATE_NOTE',records:[{value:0}]});
    assert.equal((await w.fetch(req('/private-artifact?kind='+kind,{method:'PUT',headers:{'X-JH-Service-Token':ADMIN},body}),env,{})).status,200);
    for(const key of ['/'+kind+'.json','/data/'+kind+'.json']) {
      assert.equal((await w.fetch(req(key),env,{})).status,401);
      assert.equal((await w.fetch(req(key,{headers:{Authorization:'Bearer other_tok_000000000000'}}),env,{})).status,403);
      const response=await w.fetch(req(key,{headers:{Authorization:'Bearer owner_tok_000000000000'}}),env,{});
      assert.equal(response.status,200);assert.equal((await response.json()).records[0].value,0);assert.match(response.headers.get('Cache-Control'),/no-store/);
    }
  }
});


test('native Eurodollar current packet and request status bypass old edge caches',async()=>{
 const {env}=fresh(),w=await worker(),calls=[];
 globalThis.caches={default:{async match(){throw Error('mutable USD data must bypass cache')},async put(){throw Error('mutable USD data cannot be cached')}}};
 globalThis.fetch=async(url,opts)=>{calls.push({url:String(url),opts});return Response.json({ok:true});};
 for(const key of ['eurodollar-stress.json','eurodollar-research/requests/'+'a'.repeat(64)+'.json']){
  const r=await w.fetch(req('/data/'+key),env,{waitUntil(){}});assert.equal(r.status,200);
  assert.equal(r.headers.get('Cache-Control'),'no-store');assert.equal(calls.at(-1).opts.cache,'no-store');
 }
});


test('native insider publication and request status bypass cached samples',async()=>{
 const {env}=fresh(),w=await worker(),calls=[];
 globalThis.caches={default:{async match(){throw Error('mutable insider packet must bypass cache')},async put(){throw Error('mutable insider packet cannot be cached')}}};
 globalThis.fetch=async(url,opts)=>{calls.push({url:String(url),opts});return Response.json({ok:true});};
 for(const key of ['insider-aggregate.json','insider-research/requests/'+'a'.repeat(64)+'.json']){
  const r=await w.fetch(req('/data/'+key),env,{waitUntil(){}});assert.equal(r.status,200);
  assert.equal(r.headers.get('Cache-Control'),'no-store');assert.equal(calls.at(-1).opts.cache,'no-store');
 }
});


test('native extremes publications and requests bypass cached legacy cycle labels',async()=>{
 const {env}=fresh(),w=await worker(),calls=[];
 globalThis.caches={default:{async match(){throw Error('mutable synthesis must bypass cache')},async put(){throw Error('mutable synthesis cannot be cached')}}};
 globalThis.fetch=async(url,opts)=>{calls.push({url:String(url),opts});return Response.json({ok:true});};
 for(const key of ['capitulation.json','market-extremes.json','extremes-research/requests/'+'a'.repeat(64)+'.json']){
  const r=await w.fetch(req('/data/'+key),env,{waitUntil(){}});assert.equal(r.status,200);
  assert.equal(r.headers.get('Cache-Control'),'no-store');assert.equal(calls.at(-1).opts.cache,'no-store');
 }
});

test('composite current and retired rank aliases bypass mutable edge caches',async()=>{
 const {env}=fresh(),w=await worker(),calls=[];
 globalThis.caches={default:{async match(){throw Error('composite head must bypass cache')},async put(){throw Error('composite head cannot be cached')}}};
 globalThis.fetch=async(url,opts)=>{calls.push({url:String(url),opts});return Response.json({ok:true});};
 for(const key of ['massive-research.json','massive-signals.json','massive-capability.json','polygon-options.json','polygon-ratios.json']){
  const r=await w.fetch(req('/data/'+key),env,{waitUntil(){}});assert.equal(r.status,200);
  assert.equal(r.headers.get('Cache-Control'),'no-store');assert.equal(calls.at(-1).opts.cache,'no-store');
 }
});

test('FX original publication and retired regime alias bypass edge caches',async()=>{
 const {env}=fresh(),w=await worker(),calls=[];
 globalThis.caches={default:{async match(){throw Error('FX head must bypass cache')},async put(){throw Error('FX head cannot be cached')}}};
 globalThis.fetch=async(url,opts)=>{calls.push({url:String(url),opts});return Response.json({ok:true});};
 for(const key of ['fx-quote-research.json','polygon-fx-regime.json','futures-research.json','polygon-futures-curves.json']){
  const r=await w.fetch(req('/data/'+key),env,{waitUntil(){}});assert.equal(r.status,200);
  assert.equal(r.headers.get('Cache-Control'),'no-store');assert.equal(calls.at(-1).opts.cache,'no-store');
 }
});

test('SEC current settlement research bypasses mutable caches for GET HEAD and Range',async()=>{
 const {env}=fresh(),w=await worker(),calls=[];
 globalThis.caches={default:{async match(){throw Error('SEC head must bypass cache')},async put(){throw Error('SEC head cannot be cached')}}};
 globalThis.fetch=async(url,opts)=>{calls.push({url:String(url),opts});return Response.json({contract:'sec-ftd-original-research.v1'});};
 for(const options of [{method:'GET'},{method:'HEAD'},{headers:{Range:'bytes=0-127'}}]){
  const response=await w.fetch(req('/data/squeeze-fuel.json',options),env,{waitUntil(){}});
  assert.equal(response.status,200);assert.equal(response.headers.get('Cache-Control'),'no-store');assert.equal(calls.at(-1).opts.cache,'no-store');
 }
});

test('accounting current packet bypasses caches for GET HEAD and Range',async()=>{
 const {env}=fresh(),w=await worker(),calls=[];
 globalThis.caches={default:{async match(){throw Error('accounting head must bypass cache')},async put(){throw Error('accounting head cannot be cached')}}};
 globalThis.fetch=async(url,opts)=>{calls.push({url:String(url),opts});return Response.json({contract:'financial-statement-original-research.v2'});};
 for(const options of [{method:'GET'},{method:'HEAD'},{headers:{Range:'bytes=0-127'}}]){
  const response=await w.fetch(req('/data/forensic-screen.json',options),env,{waitUntil(){}});
  assert.equal(response.status,200);assert.equal(response.headers.get('Cache-Control'),'no-store');assert.equal(calls.at(-1).opts.cache,'no-store');
 }
});
