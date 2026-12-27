/* Parakeet TDT 0.6B (NVIDIA, CC BY 4.0) on ONNX Runtime, in the files Ilya Stupakov published: sound in, words with their times and
   how sure the model was. The same code runs in the app's hidden writing page and in desktop/measure.
   make({ort, load}) -> {hear(sound)}: load(name) gives a session or, for vocab.txt, its text. */
export const FILES = { ears: 'nemo128.onnx', enc: 'encoder-model.int8.onnx', dec: 'decoder_joint-model.int8.onnx', words: 'vocab.txt' };
const FRAME = 0.08, MOST_AT_ONCE = 10;

export async function make({ ort, load }) {
  const words = []; for (const l of (await load(FILES.words)).split('\n')) { const k = l.lastIndexOf(' '); if (k > 0) words[+l.slice(k + 1)] = l.slice(0, k); }
  const ears = await load(FILES.ears), enc = await load(FILES.enc), dec = await load(FILES.dec);
  const blank = words.indexOf('<blk>'), V = blank + 1, S = 640, t = (type, data, dims) => new ort.Tensor(type, data, dims);
  const best = (a, from, to) => { let m = from; for (let i = from + 1; i < to; i++) if (a[i] > a[m]) m = i; return m; };
  async function tokens(sound) {
    const f = await ears.run({ waveforms: t('float32', sound, [1, sound.length]), waveforms_lens: t('int64', BigInt64Array.from([BigInt(sound.length)]), [1]) });
    const e = await enc.run({ audio_signal: f.features, length: f.features_lens });
    const [, D, T] = e.outputs.dims, x = e.outputs.data, long = Number(e.encoded_lengths.data[0]);
    let s1 = t('float32', new Float32Array(2 * S), [2, 1, S]), s2 = t('float32', new Float32Array(2 * S), [2, 1, S]), last = blank;
    const out = [], one = new Float32Array(D);
    for (let k = 0, n = 0; k < long;) {
      for (let d = 0; d < D; d++) one[d] = x[d * T + k];
      const r = await dec.run({ encoder_outputs: t('float32', one.slice(), [1, D, 1]), targets: t('int32', Int32Array.from([last]), [1, 1]), target_length: t('int32', Int32Array.from([1]), [1]), input_states_1: s1, input_states_2: s2 });
      const y = r.outputs.data, w = best(y, 0, V), jump = best(y, V, y.length) - V;
      if (w !== blank) {
        let sum = 0; for (let i = 0; i < V; i++) sum += Math.exp(y[i] - y[w]);
        out.push({ p: words[w], at: k * FRAME, sure: 1 / sum }); s1 = r.output_states_1; s2 = r.output_states_2; last = w; n++;
      }
      if (jump) { k += jump; n = 0; } else if (w === blank || n >= MOST_AT_ONCE) { k++; n = 0; }
    }
    return out;
  }
  // pieces -> words -> sentences, in the shape Whisper's answers have: [{timestamp:[s, s], text, words:[[s, word, sure]]}]
  async function hear(sound) {
    const ws = [];
    for (const k of await tokens(sound)) {
      if (/^<.*>$/.test(k.p)) continue;
      if (k.p.startsWith('▁') || !ws.length) ws.push([k.at, k.p.replace(/^▁/, ''), k.sure]); else { const w = ws[ws.length - 1]; w[1] += k.p; w[2] = Math.min(w[2], k.sure); }
    }
    const out = []; let cur = [];
    const put = (end) => { if (cur.length) out.push({ timestamp: [cur[0][0], end], text: cur.map((w) => w[1]).join(' '), words: cur }); cur = []; };
    ws.filter((w) => w[1]).forEach((w, i, all) => { cur.push(w); const next = all[i + 1]; if (/[.?!]$/.test(w[1]) || cur.length >= 60 || (next && next[0] - w[0] > 2)) put(next ? next[0] : sound.length / 16000); });
    put(sound.length / 16000);
    return out;
  }
  return { hear };
}
