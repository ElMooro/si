// The page that writes sound out as words, inside the JustHodl app and on this computer alone (src/main/videos.js opens it hidden).
// Two free speech models: OpenAI's Whisper base (MIT licence, about 80 MB) run by transformers.js (Apache 2.0), and, once he said yes to
// its download, NVIDIA's Parakeet 0.6B for English (CC BY 4.0, about 650 MB, parakeet.js), which makes less than half the mistakes
// (measured in desktop/measure). With both, Parakeet's words are the reading and Whisper's are the second one that shows where they may
// be wrong. The app fetches a model once and keeps it (src/main/modelfiles.js). No sound and no words leave the computer from here.
const MODEL = 'onnx-community/whisper-base', LARGE = 'istupakov/parakeet-tdt-0.6b-v2-onnx', Cut = window.JHListenCut, Check = window.JHTranscriptCheck;
const ask = new URLSearchParams(location.search), STAND = ask.get('stand') === '1', BIG = ask.get('big') === '1';
const S = { stage: 'idle', windows: 0, written: 0, upTo: 0, lang: '', from: '', segs: [], second: [], by: 'whisper', why: '', took: 0 };
const cutter = new Cut.Cutter(), queue = [];
let model = null, large = null, busy = false, ended = false;

function wasm(w) {
  w.wasmPaths = { mjs: new URL('ort-wasm-simd-threaded.asyncify.mjs', location.href).href, wasm: new URL('ort-wasm-simd-threaded.asyncify.wasm', location.href).href };
  w.numThreads = self.crossOriginIsolated ? Math.max(1, Math.min(8, Math.floor((navigator.hardwareConcurrency || 2) / 2))) : 1;
}
async function open() {
  if (STAND) return { hear: async (s) => [{ timestamp: [0, s.length / Cut.RATE], text: `heard ${Math.round(s.length / Cut.RATE)} seconds` }], lang: async () => 'en' };   // tests: no model, only what was heard
  const { pipeline, env, Tensor } = await import('./transformers.min.js');
  env.allowLocalModels = true; env.allowRemoteModels = false; env.localModelPath = '/models/'; env.useBrowserCache = false;
  wasm(env.backends.onnx.wasm);
  const asr = await pipeline('automatic-speech-recognition', MODEL, { dtype: 'q8', device: 'wasm' });
  return {
    hear: async (s, lang) => (await asr(s, { return_timestamps: true, language: lang, task: lang === 'en' ? 'transcribe' : 'translate' })).chunks || [],
    // which language is spoken: the model's own first guess
    lang: async (s) => {
      const g = asr.model.generation_config, { input_features } = await asr.processor(s);
      const { logits } = await asr.model({ input_features, decoder_input_ids: new Tensor('int64', [BigInt(g.decoder_start_token_id)], [1, 1]) });
      let best = 'en', top = -Infinity;
      for (const [t, id] of Object.entries(g.lang_to_id)) if (logits.data[id] > top) { top = logits.data[id]; best = t.replace(/[<|>]/g, ''); }
      return best;
    },
  };
}
async function openLarge() {
  if (STAND) return { hear: async (s) => [{ timestamp: [0, s.length / Cut.RATE], text: ask.get('says') || `heard ${Math.round(s.length / Cut.RATE)} seconds` }] };
  const [ort, { make }] = await Promise.all([import('./ort.webgpu.min.mjs'), import('./parakeet.js')]);
  wasm(ort.env.wasm);
  return make({ ort, load: async (f) => {
    const r = await fetch(`/models/${LARGE}/${f}`); if (!r.ok) throw new Error(`${f}: ${r.status}`);
    return f.endsWith('.txt') ? r.text() : ort.InferenceSession.create(new Uint8Array(await r.arrayBuffer()), { executionProviders: ['wasm'] });
  } });
}
async function work() {
  if (busy) return; busy = true;
  try {
    if (!model) { S.stage = 'fetching'; model = await open(); }
    if (BIG && large === null && (STAND || S.lang === '' || S.lang === 'en')) { S.stage = 'fetching'; try { large = await openLarge(); } catch (e) { large = false; S.note = 'larger model: ' + String(e && e.message || e).slice(0, 200); } }
    while (queue.length) {
      S.stage = 'writing';
      const w = queue.shift(), t0 = performance.now();
      if (!Cut.silent(w.sound)) {
        if (!S.lang) { try { S.lang = await model.lang(w.sound); } catch (e) { S.lang = 'en'; S.note = 'language: ' + String(e && e.message || e).slice(0, 120); } }
        S.from = S.lang === 'en' ? '' : S.lang;                                                  // every note is in English: another language is translated by the same free model
        const keep = (list, ch) => { if (!Cut.babble(ch.map((c) => c.text).join(' '))) list.push(...Cut.place(w, ch)); }, small = await model.hear(w.sound, S.lang);
        if (large && S.lang === 'en') {                                                         // the larger model knows English alone
          S.by = 'parakeet';
          keep(S.segs, (await large.hear(w.sound)).map((c) => ({ ...c, text: Check.figures(c.text) }))); keep(S.second, small);
        } else keep(S.segs, small);
      }
      S.took += performance.now() - t0; S.written++; S.upTo = Math.round(w.at + w.sound.length / Cut.RATE * w.speed);
    }
    S.stage = ended ? 'done' : 'waiting';
  } catch (e) { S.stage = 'failed'; S.why = String(e && e.message || e).slice(0, 300); }
  busy = false;
}
const more = (ws) => { queue.push(...ws); S.windows += ws.length; if (S.stage !== 'failed') work(); };
window.jhWriter = {
  warm: () => { work(); return true; },
  add: (json) => { const p = JSON.parse(json), b = atob(p.pcm), u = new Uint8Array(b.length); for (let i = 0; i < b.length; i++) u[i] = b.charCodeAt(i); more(cutter.add(p.at, p.speed, new Int16Array(u.buffer))); return true; },
  end: () => { ended = true; more(cutter.flush()); return true; },
  look: () => JSON.stringify({ ...S, segs: S.stage === 'done' ? S.segs : undefined, second: S.stage === 'done' ? S.second : undefined, threads: self.crossOriginIsolated }),
};
