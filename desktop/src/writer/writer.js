// The page that writes sound out as words, inside the JustHodl app and on this computer alone (src/main/videos.js opens it hidden).
// The speech model is OpenAI's Whisper (MIT licence) run by transformers.js (Apache 2.0); it is fetched once from Hugging Face,
// about 80 MB, and kept by the app. No sound and no words leave the computer from here.
const MODEL = 'onnx-community/whisper-base', Cut = window.JHListenCut;
const S = { stage: 'idle', got: 0, size: 0, windows: 0, written: 0, upTo: 0, lang: '', segs: [], why: '', took: 0 };
const cutter = new Cut.Cutter(), queue = [];
let model = null, busy = false, ended = false;
const files = new Map();

async function open() {
  if (new URLSearchParams(location.search).get('stand') === '1') {                              // tests: no model, only what was heard
    return { hear: async (s) => ({ chunks: [{ timestamp: [0, s.length / Cut.RATE], text: `heard ${Math.round(s.length / Cut.RATE)} seconds` }] }), lang: async () => 'en' };
  }
  const { pipeline, env, Tensor } = await import('./transformers.min.js');
  env.allowLocalModels = false;
  const w = env.backends.onnx.wasm;
  w.wasmPaths = { mjs: new URL('ort-wasm-simd-threaded.asyncify.mjs', location.href).href, wasm: new URL('ort-wasm-simd-threaded.asyncify.wasm', location.href).href };
  w.numThreads = self.crossOriginIsolated ? Math.max(1, Math.min(8, Math.floor((navigator.hardwareConcurrency || 2) / 2))) : 1;
  const asr = await pipeline('automatic-speech-recognition', MODEL, {
    dtype: 'q8', device: 'wasm',
    progress_callback: (p) => { if (p.status === 'progress' && p.total) { files.set(p.file, [p.loaded, p.total]); S.got = S.size = 0; for (const [a, b] of files.values()) { S.got += a; S.size += b; } } },
  });
  return {
    hear: (s, lang) => asr(s, { return_timestamps: true, language: lang, task: 'transcribe' }),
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
async function work() {
  if (busy) return; busy = true;
  try {
    if (!model) { S.stage = 'fetching'; model = await open(); }
    while (queue.length) {
      S.stage = 'writing';
      const w = queue.shift(), t0 = performance.now();
      if (!Cut.silent(w.sound)) {
        if (!S.lang) { try { S.lang = await model.lang(w.sound); } catch (e) { S.lang = 'en'; S.note = 'language: ' + String(e && e.message || e).slice(0, 120); } }
        const r = await model.hear(w.sound, S.lang), text = (r.chunks || []).map((c) => c.text).join(' ');
        if (!Cut.babble(text)) S.segs.push(...Cut.place(w, r.chunks));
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
  look: () => JSON.stringify({ ...S, segs: S.stage === 'done' ? S.segs : undefined, threads: self.crossOriginIsolated }),
};
