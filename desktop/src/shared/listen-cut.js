/* listen-cut: the arithmetic of writing sound out on this computer. The sound of a video arrives in pieces of a few seconds; the
   speech model hears up to 30 seconds at a time, so the pieces are joined and cut again at the quietest moment near the end of
   each half minute, never in the middle of a word if it can be helped. No page or app code in here, so it is tested by itself. */
(function (root, make) { if (typeof module === 'object' && module.exports) module.exports = make(); else root.JHListenCut = make(); })(typeof self !== 'undefined' ? self : this, function () {
  'use strict';
  var RATE = 16000, MOST = 29 * RATE, LEAST = 20 * RATE, HUSH = 0.004;

  function loud(a, from, to) { var s = 0, i = from; for (; i < to; i++) s += a[i] * a[i]; return Math.sqrt(s / Math.max(1, to - from)); }
  // where to cut: the quietest fifth of a second between LEAST and MOST
  function quietest(a) {
    var w = RATE / 5, best = MOST, low = Infinity;
    for (var i = LEAST; i + w <= MOST; i += w / 2) { var l = loud(a, i, i + w); if (l < low) { low = l; best = i + w / 2; } }
    return Math.round(best);
  }
  // pieces in, windows out: {at: second of the video, speed, sound: Float32Array}
  function Cutter() { this.hold = new Float32Array(0); this.at = 0; this.speed = 1; }
  Cutter.prototype.add = function (at, speed, pcm) {
    var out = [], held = this.hold.length;
    if (held && Math.abs(this.at + held / RATE * this.speed - at) > 1.5) { out = this.flush(); held = 0; }   // an advert or a jump: start again
    if (!held) { this.at = at; this.speed = speed || 1; }
    var next = new Float32Array(held + pcm.length); next.set(this.hold);
    for (var i = 0; i < pcm.length; i++) next[held + i] = pcm[i] / 32768;
    this.hold = next;
    while (this.hold.length >= MOST) out.push(this.take(quietest(this.hold)));
    return out;
  };
  Cutter.prototype.take = function (n) { var w = { at: this.at, speed: this.speed, sound: this.hold.slice(0, n) }; this.hold = this.hold.slice(n); this.at += n / RATE * this.speed; return w; };
  Cutter.prototype.flush = function () { return this.hold.length > RATE / 2 ? [this.take(this.hold.length)] : (this.hold = new Float32Array(0), []); };

  var silent = function (sound) { for (var i = 0, w = RATE; i < sound.length; i += w) if (loud(sound, i, Math.min(sound.length, i + w)) > HUSH) return false; return true; };
  // the model makes things up over music and noise, mostly by saying one thing again and again
  function babble(text) {
    var w = String(text || '').toLowerCase().replace(/[^\p{L}\p{N}\s']/gu, ' ').split(/\s+/).filter(Boolean);
    if (!w.length) return true;
    return w.length >= 12 && new Set(w).size / w.length < 0.2;
  }
  // the model's answer for one window -> [[ms, ms, text]] on the video's own clock
  function place(win, chunks) {
    var long = win.sound.length / RATE;
    return (chunks || []).map(function (c) {
      var a = Math.min(long, Math.max(0, +(c.timestamp || [])[0] || 0)), b = c.timestamp && c.timestamp[1] != null ? Math.min(long, +c.timestamp[1]) : long;
      return [Math.round((win.at + a * win.speed) * 1000), Math.round(Math.max(0, b - a) * win.speed * 1000), String(c.text || '').trim()];
    }).filter(function (s) { return s[2]; });
  }
  return { RATE: RATE, Cutter: Cutter, silent: silent, babble: babble, place: place };
});
