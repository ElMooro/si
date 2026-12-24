// 2026-12-24 (Khalid: "Make sure you put an icon for sharadar under go so i can review its data"): his Sharadar data, licensed to
// him for personal use, opens to his own signed-in account and nobody else. GET only; the questions are the desk's own four, each
// with its own few words let through; the engine behind (justhodl-sharadar-desk) answers this Worker's service token alone.
const DESK = "https://zs7yunic3eb7rupxolif3rfxdq0hlnoa.lambda-url.us-east-1.on.aws";
const ASKS = {
  board: {},
  find: { q: /^[\w .&'\-]{1,40}$/ },
  ticker: { t: /^[A-Za-z][A-Za-z0-9.\-]{0,11}$/, part: /^(info|prices|value|fin|insiders|funds|holders|news)$/ },
  rows: { table: /^[A-Za-z0-9]{2,12}$/, t: /^[A-Za-z][A-Za-z0-9.\-]{0,11}$/, from: /^\d{4}-\d{2}-\d{2}$/, to: /^\d{4}-\d{2}-\d{2}$/, dim: /^[AM]R[QTY]$/, limit: /^\d{1,4}$/ },
};

export function deskQuestion(url) {
  const m = /^\/owner-api\/sharadar\/([a-z]+)$/.exec(url.pathname);
  if (!m || !Object.hasOwn(ASKS, m[1])) return null;
  const q = new URLSearchParams();
  for (const [name, shape] of Object.entries(ASKS[m[1]])) {
    const v = url.searchParams.get(name);
    if (v === null || v === "") continue;
    if (!shape.test(v)) return { bad: name };
    q.set(name, v);
  }
  const s = q.toString();
  return { path: "/" + m[1] + (s ? "?" + s : "") };
}

export async function sharadarDesk(request, env, url, { resolveIdentity, corsHeaders, fetcher = fetch }) {
  const say = (status, doc) => new Response(JSON.stringify(doc), { status, headers: { ...corsHeaders(), "Content-Type": "application/json", "Cache-Control": "private, no-store", Vary: "Authorization" } });
  const who = await resolveIdentity(request, env);
  if (who.role === "anon") return say(401, { error: "sign in to see this" });
  if (who.role !== "owner" && who.role !== "service") return say(403, { error: "this data belongs to one account" });
  if (request.method !== "GET") return say(405, { error: "read only" });
  const ask = deskQuestion(url);
  if (!ask) return say(404, { error: "unknown question" });
  if (ask.bad) return say(400, { error: "that " + (ask.bad === "t" ? "ticker" : ask.bad) + " is not written right" });
  if (!env.ADMIN_TOKEN) return say(503, { error: "the private data service is not ready" });
  try {
    const up = await fetcher(DESK + ask.path, { headers: { "X-JH-Service-Token": env.ADMIN_TOKEN }, redirect: "manual", cache: "no-store" });  // Workers refuse redirect "error" and throw
    if (up.status >= 300 && up.status < 400) return say(503, { error: "the private data service did not answer" });
    return new Response(up.body, { status: up.status, headers: { ...corsHeaders(), "Content-Type": "application/json", "Cache-Control": "private, no-store", Vary: "Authorization" } });
  } catch (_) { return say(503, { error: "the private data service did not answer" }); }
}
