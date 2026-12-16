#!/usr/bin/env python3
"""Deploy-time reskin v4 (was v2) — GENERALIZED hue engine (replaces the literal map).

Why v2: the legacy site spans build eras with 400+ distinct cool-toned color
literals plus 1,000+ rgb()/hsl() forms; enumerating them is unwinnable. This
engine parses EVERY color literal in EVERY format and classifies by HSL:

  cool band (hue 165–300, cyan→blue→purple):
      saturated  -> amber accent tier by lightness (#F0B429 / #C9942E / #8a6a25)
      desaturated (slate/tinted grays) -> warm structural ramp by lightness
  neon greens  -> calm semantic green (#6fce8a / #3f7d55)
  pinks/reds   -> calm semantic red   (#E07A6A / #B85C4E)
  amber family -> normalized (#F0B429 / #C9942E / #FFD45E)
  true neutrals (sat<6%) -> untouched

Formats: #rgb #rgba #rrggbb #rrggbbaa, rgb()/rgba() (int+%), hsl()/hsla().
Alpha is always preserved. Idempotent (amber outputs are fixed points).
Scope: recursive _site/**/*.{html,css,js,svg}. Excluded: index.html (native),
service-worker.js, jh-theme.css (token source), any path containing
'screener' (PROTECTED). Sources untouched; artifact-only; never fails deploys.
"""
import colorsys
import hashlib as _hl
_NAV_V = "0"
try:
    _NAV_V = _hl.md5(open("jh-nav-drawer.js","rb").read()).hexdigest()[:8]
except Exception:
    pass
_SORT_V = "0"
try:
    _SORT_V = _hl.md5(open("jh-sortable.js","rb").read()).hexdigest()[:8]
except Exception:
    pass

import re
import sys
from pathlib import Path

# v4 (2026-12-14, Khalid: "All heatmaps and almost all pages of engines need major iux design improvements bcs
# they look like crap"): the site now follows chart.html's look -- near-black neutral structure, graded greens and
# reds that KEEP their lightness steps (v2/v3 squashed every green into 2 tones, so heat maps lost their scale),
# and calm cool accents that keep their own hue family instead of all turning amber (charts lost series identity).
NEUTRAL_RAMP = ["0b0c0e", "111318", "15181f", "1c2029", "262a35", "323642", "4a4e5a", "6a6e7a",
                "8b8f9a", "a9adb7", "c8cbd3", "dfe2e8", "eef0f4", "f8f9fb"]
GREEN_RAMP = ["0a1f1a", "0d2b24", "0f3b31", "0f5243", "0b6e5b", "089981", "22ab94", "4cc5ab", "6fd3bd",
              "8bdcc8", "c3eee2"]
RED_RAMP = ["240d10", "331216", "47161c", "661c25", "8f222e", "c22a38", "f23645", "f6646f", "f7838b",
            "f9a0a6", "fcd3d6"]
AMBER_RAMP = ["4a3510", "b07a12", "f0a92c", "f6c25a", "fbe3a8"]
ORANGE_RAMP = ["4a2a10", "b8620f", "f28c28", "f7ad66", "fbd9b6"]
CYAN_RAMP = ["136070", "1590a8", "33b5cf", "7fd3e3", "c4ebf3"]
BLUE_RAMP = ["1c3a8f", "2962ff", "5b8cff", "93b4ff", "cddcff"]
PURPLE_RAMP = ["41308a", "6a4fd1", "9277e6", "b9a6f0", "ddd3f8"]
WARM_RAMP = NEUTRAL_RAMP          # kept for older ops scripts that import the name
SKIP_NAMES = {"index.html", "service-worker.js", "jh-theme.css", "chart.html", "jh-chart.html", "jh-chart-engine.js", "jh-chart-tvux.js", "jh-chart-studio.js", "jh-chart-indux.js", "jh-chart-tvrail.js", "jh-chart-vol-events.js", "jh-chart-tape.js", "jh-chart-patterns.js", "jh-chart-sd-sr.js", "jh-chart-turns.js"}


def hsl(r, g, b):
    h, l, s = colorsys.rgb_to_hls(r / 255, g / 255, b / 255)
    return h * 360, s, l


def _lum(hexv):
    return hsl(int(hexv[0:2], 16), int(hexv[2:4], 16), int(hexv[4:6], 16))[2]


def pick(table, l):
    """the ramp step whose own lightness is nearest -- so every step maps to itself (idempotent)"""
    return min(table, key=lambda hexv: abs(_lum(hexv) - l))


def ramp(l):
    return pick(NEUTRAL_RAMP, l)


def map_rgb(r, g, b):
    """Return new hex-string (no '#') or None.

    LIGHTNESS DECIDES THE STEP, HUE DECIDES THE FAMILY. Dull colours (any hue) are structure and go to the
    near-black neutral ramp; strong colours keep their family (green, red, amber, orange, cyan, blue, purple)
    and are snapped to that family's ramp at the step nearest their own lightness, so a scale of five greens
    stays a scale of five greens. True neutrals are untouched. Every ramp value is a fixed point."""
    h, s, l = hsl(r, g, b)
    if s < 0.06:
        return None                                   # true neutral
    chroma = (max(r, g, b) - min(r, g, b)) / 255.0
    if l > 0.80 and chroma < 0.14:
        return pick(NEUTRAL_RAMP, l)                  # near-white tints (e1e8f4 body text) are text, not colour
    strong = s >= 0.40 or (s >= 0.28 and 0.18 <= l <= 0.82)
    if not strong:
        return pick(NEUTRAL_RAMP, l)                  # slate / warm brown / tinted gray = structure
    if 85 <= h < 178:
        return pick(GREEN_RAMP, l)
    if h >= 330 or h < 15:
        return pick(RED_RAMP, l)
    if 300 <= h < 330:                                # pinks read as red on this site
        return pick(RED_RAMP, l)
    if 15 <= h < 36:
        return pick(ORANGE_RAMP, l)
    if 36 <= h < 65:
        return pick(AMBER_RAMP, l)
    if 65 <= h < 85:
        return None                                   # yellow-greens: left as drawn
    if l < 0.22:
        return pick(NEUTRAL_RAMP, l)                  # dark navies / dark purples = structure
    if 178 <= h < 205:
        return pick(CYAN_RAMP, l)
    if 205 <= h < 248:
        return pick(BLUE_RAMP, l)
    return pick(PURPLE_RAMP, l)


def hex_to_rgb(hs):
    hs = hs.lstrip("#")
    if len(hs) in (3, 4):
        hs = "".join(c * 2 for c in hs[: 3 if len(hs) == 3 else 4])
    return int(hs[0:2], 16), int(hs[2:4], 16), int(hs[4:6], 16), hs[6:8]


# (?<!&): "&#9881;" / "&#128202;" are HTML character references, not colours (v4 found a gear icon turned into text)
RE_HEX = re.compile(r"(?<![&\w])#([0-9a-fA-F]{8}|[0-9a-fA-F]{6}|[0-9a-fA-F]{4}|[0-9a-fA-F]{3})\b")
RE_FN = re.compile(r"\b(rgba?|hsla?)\(\s*([^)]{3,60})\)")


def sub_hex(m):
    r, g, b, a = hex_to_rgb(m.group(0))
    new = map_rgb(r, g, b)
    return m.group(0) if new is None else "#" + new + a.lower()


def sub_fn(m):
    kind, body = m.group(1).lower(), m.group(2)
    # ops 5176: never touch colour calls whose arguments are JS expressions --
    # a template placeholder or a nested call means this is code, not a colour
    # literal, and rewriting it truncates the expression (chart-pro, 2026-09-03)
    if "(" in body:
        return m.group(0)
    if "${" in body or "`" in body:
        # v4: rgba(38,255,175,${a}) -- literal channels with a code alpha are still a colour; map the
        # three channels and keep the rest of the call exactly as written (heat maps draw this way)
        bits = body.split(",", 3)
        if kind.startswith("rgb") and len(bits) == 4 and all(re.fullmatch(r"\s*\d{1,3}\s*", b) for b in bits[:3]):
            new = map_rgb(*(int(b) for b in bits[:3]))
            if new is None:
                return m.group(0)
            return "%s(%d,%d,%d,%s)" % (m.group(1), int(new[0:2], 16), int(new[2:4], 16), int(new[4:6], 16), bits[3])
        return m.group(0)
    parts = [p.strip() for p in re.split(r"[,/]", body) if p.strip()]
    try:
        if kind.startswith("hsl"):
            h = float(re.sub(r"[^\d.\-]", "", parts[0]))
            s = float(parts[1].rstrip("%")) / 100
            l = float(parts[2].rstrip("%")) / 100
            r, g, b = (round(c * 255) for c in colorsys.hls_to_rgb(h / 360, l, s))
        else:
            def val(p):
                return round(float(p.rstrip("%")) * 2.55) if p.endswith("%") else round(float(p))
            r, g, b = val(parts[0]), val(parts[1]), val(parts[2])
        alpha = parts[3] if len(parts) > 3 else None
        new = map_rgb(r, g, b)
        if new is None:
            return m.group(0)
        nr, ng, nb = int(new[0:2], 16), int(new[2:4], 16), int(new[4:6], 16)
        return (f"rgba({nr},{ng},{nb},{alpha})" if alpha is not None
                else f"rgb({nr},{ng},{nb})")
    except Exception:
        return m.group(0)


WARM_FIX = {"0c0b09": "0b0c0e", "12110c": "111318", "17150e": "15181f", "1b1a15": "15181f", "14120c": "111318",
            "2a2618": "1c2029", "2b2820": "262a35", "3a3628": "323642", "4a463a": "4a4e5a", "5b5546": "4a4e5a",
            "6a6455": "6a6e7a", "7d7663": "787b86", "8a836f": "8b8f9a", "8d8672": "8b8f9a", "b5ad99": "a9adb7",
            "d8d1bf": "c8cbd3", "e8e2d4": "dfe2e8"}
RE_WARM = re.compile(r"(?<![&\w])#(" + "|".join(WARM_FIX) + r")\b", re.I)


def warm_fix(s):
    return RE_WARM.sub(lambda m: "#" + WARM_FIX[m.group(1).lower()], s)


THEME_META = re.compile(r'(<meta[^>]*name="theme-color"[^>]*content=")[^"]*(")', re.I)

def reskin_text(s):
    s2 = RE_HEX.sub(sub_hex, s)
    s2 = RE_FN.sub(sub_fn, s2)
    return s2


def main(root):
    root = Path(root)
    total_f = changed = 0
    for p in root.rglob("*"):
        if p.suffix.lower() not in (".html", ".css", ".js", ".svg"):
            continue
        if p.name in SKIP_NAMES or "screener" in str(p).lower():
            continue
        total_f += 1
        try:
            s = p.read_text(encoding="utf-8", errors="replace")
            if "jh-reskin-skip" in s:
                # files that chose their own palette keep it -- only the old Amber Terminal warm-brown
                # structure tones move to the near-black neutral ramp, so they sit on the same surfaces
                s2 = warm_fix(s)
                if s2 != s:
                    p.write_text(s2, encoding="utf-8")
                    changed += 1
                continue
            s2 = reskin_text(s)
            if p.suffix.lower() == ".html":
                if THEME_META.search(s2):
                    s2 = THEME_META.sub(lambda m: m.group(1) + "#0b0c0e" + m.group(2), s2)
                else:
                    # page never had a theme-color tag at all (89% of pages, discovered via
                    # pricing.html) — insert one; a regex substitution can't create what isn't there
                    for anchor in ("<head>", "<HEAD>"):
                        if anchor in s2:
                            s2 = s2.replace(
                                anchor, anchor + '<meta name="theme-color" content="#0b0c0e">', 1)
                            break
            if (p.suffix.lower() == ".html"
                    and "/jh-chart-theme.js" not in s2):
                for anchor in ("<head>", "<HEAD>"):
                    if anchor in s2:
                        s2 = s2.replace(
                            anchor,
                            anchor + '<script src="/jh-chart-theme.js"></script>',
                            1)
                        break
            if p.suffix.lower() == ".html" and "/jh-footer.js" not in s2:
                for tag in ("</body>", "</BODY>"):
                    if tag in s2:
                        s2 = s2.replace(tag, '<script src="/jh-footer.js" defer></script>' + tag, 1)
                        break
            if p.suffix.lower() == ".html" and 'src="/jh-nav-drawer.js"' in s2:
                s2 = s2.replace('src="/jh-nav-drawer.js"', 'src="/jh-nav-drawer.js?v=' + _NAV_V + '"')  # ops 3272: normalize hardcoded tags
            if p.suffix.lower() == ".html" and "/jh-nav-drawer.js" not in s2:
                # any BRAND-NEW page (built after the original one-time chrome sweep) needs this
                # too, or it silently ships with no topbar/sidebar — make it self-healing like
                # chart-theme/footer rather than relying on a one-time historical edit forever.
                for tag in ("</body>", "</BODY>"):
                    if tag in s2:
                        s2 = s2.replace(tag, '<script src="/jh-nav-drawer.js?v=' + _NAV_V + '" defer></script>' + tag, 1)
                        break
            if p.suffix.lower() == ".html" and "/jh-sortable.js" not in s2 and "jh-sortable-skip" not in s2:
                # Khalid 2026-11-04: every table on every page sorts ascending / descending — one shared script,
                # injected like the footer and the nav drawer so no page can ship without it.
                for tag in ("</body>", "</BODY>"):
                    if tag in s2:
                        s2 = s2.replace(tag, '<script src="/jh-sortable.js?v=' + _SORT_V + '" defer></script>' + tag, 1)
                        break
            if s2 != s:
                p.write_text(s2, encoding="utf-8")
                changed += 1
        except Exception as e:
            print(f"reskin WARN {p.name}: {e}")
    print(f"reskin v4 (near-black, graded): {changed}/{total_f} files rewritten "
          f"(index/screener/sw/theme untouched)")


if __name__ == "__main__":
    try:
        main(sys.argv[1] if len(sys.argv) > 1 else "_site")
    except Exception as e:
        print("reskin WARN (deploy proceeds unskinned):", e)
    sys.exit(0)
