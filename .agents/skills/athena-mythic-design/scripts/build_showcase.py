#!/usr/bin/env python3
"""build_showcase.py: regenerate examples/mythic-showcase.html.

The showcase is the self-contained reference plate for the Mythic Engraved
Atelier: five copperplate engravings generated inline from svg_plates.py
(zero external assets), the full token sheet as CSS custom properties, ruled
masthead, hero lockup, specimen table, interactive token inspector,
double-framed terminal plate with copy button, the six quality gates, and a
colophon. Runs offline with pure stdlib:

    python build_showcase.py

The script self-audits the output before writing: no pure white/black hex
literals, a double-ruled border present, and a CSS mask-image present.
"""
import re
import sys
from pathlib import Path

sys.dont_write_bytecode = True  # keep the skill tree free of __pycache__

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from svg_plates import build_preset, plate_to_plan, plan_to_svg_string  # noqa: E402

OUT = HERE.parent / "examples" / "mythic-showcase.html"

TEMPLATE = r"""<!DOCTYPE html>
<html lang="en" data-theme="parchment">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Mythic Engraved Atelier · Reference Plate</title>
<style>
:root, [data-theme="parchment"] {
  --paper: #f2efe6;
  --paper-elevated: #ebe6d8;
  --ink: #16140f;
  --ink-muted: #5c5649;
  --rule: rgba(22, 20, 15, 0.16);
  --rule-strong: rgba(22, 20, 15, 0.34);
  --accent: #b0501f;
  --grain-opacity: 0.035;
  --grain-image: url("data:image/svg+xml;utf8,<svg xmlns='http://www.w3.org/2000/svg' width='260' height='260'><filter id='g'><feTurbulence type='fractalNoise' baseFrequency='0.82' numOctaves='2' stitchTiles='stitch'/><feColorMatrix type='matrix' values='0 0 0 0 0.09 0 0 0 0 0.08 0 0 0 0 0.06 0 0 0 0.6 0'/></filter><rect width='260' height='260' filter='url(%23g)'/></svg>");
}
[data-theme="obsidian"] {
  --paper: #16140f;
  --paper-elevated: #1e1b15;
  --ink: #e8e2d5;
  --ink-muted: #9a9180;
  --rule: rgba(232, 226, 213, 0.16);
  --rule-strong: rgba(232, 226, 213, 0.34);
  --accent: #c86d3b;
  --grain-opacity: 0.04;
  --grain-image: url("data:image/svg+xml;utf8,<svg xmlns='http://www.w3.org/2000/svg' width='260' height='260'><filter id='g'><feTurbulence type='fractalNoise' baseFrequency='0.82' numOctaves='2' stitchTiles='stitch'/><feColorMatrix type='matrix' values='0 0 0 0 0.57 0 0 0 0 0.55 0 0 0 0 0.51 0 0 0 0.5 0'/></filter><rect width='260' height='260' filter='url(%23g)'/></svg>");
}
:root {
  --font-display: "EB Garamond", "Cormorant Garamond", "Iowan Old Style", "Palatino Linotype", Palatino, Georgia, serif;
  --font-mono: "IBM Plex Mono", "JetBrains Mono", "SFMono-Regular", Menlo, Consolas, "Liberation Mono", monospace;
}
*, *::before, *::after { box-sizing: border-box; }
html { scroll-behavior: smooth; }
body {
  margin: 0;
  background: var(--paper);
  color: var(--ink);
  font: 400 17px/1.55 var(--font-display);
  transition: background 180ms ease, color 180ms ease;
}
.grain {
  position: fixed; inset: 0; pointer-events: none; z-index: 70;
  opacity: var(--grain-opacity);
  background-image: var(--grain-image);
}
.viewport-frame {
  position: fixed; inset: 12px;
  border: 3px double var(--rule-strong);
  pointer-events: none; z-index: 80;
}
.plate { max-width: 1080px; margin: 0 auto; padding: 40px 56px 72px; }
.eyebrow {
  font: 500 11px/1 var(--font-mono);
  letter-spacing: 0.18em;
  color: var(--ink-muted);
  margin: 0 0 24px;
}
.meta {
  font: 400 12px/1 var(--font-mono);
  letter-spacing: 0.12em;
  color: var(--ink-muted);
}
/* masthead */
.masthead {
  display: grid;
  grid-template-columns: auto 1fr auto auto;
  align-items: stretch;
  min-height: 88px;
  border-bottom: 1px solid var(--rule);
}
.masthead > * {
  display: flex; align-items: center;
  padding: 0 24px;
  border-left: 1px solid var(--rule);
}
.masthead > :first-child { border-left: 0; padding-left: 0; }
.wordmark {
  display: flex; flex-direction: column; justify-content: center; gap: 4px;
  text-decoration: none; color: var(--ink);
}
.wordmark b { font: 500 21px/1 var(--font-display); letter-spacing: 0.06em; }
.wordmark span { font: 500 10px/1 var(--font-mono); letter-spacing: 0.34em; color: var(--ink-muted); }
.masthead-eyebrow { margin: 0; }
.masthead nav { gap: 20px; }
.masthead nav a {
  font: 500 12px/1 var(--font-mono);
  letter-spacing: 0.14em;
  color: var(--ink-muted);
  text-decoration: none;
  transition: color 180ms ease, opacity 180ms ease;
}
.masthead nav a:hover { color: var(--ink); }
.theme-toggle {
  font: 500 12px/1 var(--font-mono);
  letter-spacing: 0.14em;
  color: var(--ink-muted);
  background: none;
  border: 1px solid var(--rule);
  padding: 10px 14px;
  cursor: pointer;
  align-self: center;
  transition: color 180ms ease, opacity 180ms ease;
}
.theme-toggle:hover { opacity: 0.72; }
:focus-visible { outline: 1px solid var(--accent); outline-offset: 2px; }
/* hero */
.hero { display: grid; grid-template-columns: 1.05fr 0.95fr; gap: 48px; padding-block: 88px 96px; }
.hero h1 { font: 500 64px/1.02 var(--font-display); margin: 0 0 32px; }
.epigraph {
  font: italic 400 21px/1.5 var(--font-display);
  color: var(--ink-muted);
  border-top: 1px solid var(--rule);
  border-bottom: 1px solid var(--rule);
  padding: 16px 0;
  max-width: 44ch;
  margin: 0 0 24px;
}
.hero .meta { margin: 0; }
.plate--parchment { background: #f2efe6; }
.plate--obsidian { background: #16140f; }
.hero-figure, .gallery figure {
  margin: 0;
  border: 1px solid var(--rule);
  padding: 20px;
}
.hero-figure svg, .gallery svg {
  display: block; width: 100%; height: auto;
  mask-image: radial-gradient(ellipse 80% 80% at 50% 45%, black 38%, transparent 78%);
  -webkit-mask-image: radial-gradient(ellipse 80% 80% at 50% 45%, black 38%, transparent 78%);
}
.hero-figure figcaption, .gallery figcaption {
  font: 400 12px/1 var(--font-mono);
  letter-spacing: 0.12em;
  color: var(--ink-muted);
  margin-top: 14px;
}
/* sections */
.section-head {
  display: flex; align-items: baseline; justify-content: space-between; gap: 24px;
  border-bottom: 1px solid var(--rule-strong);
  padding-bottom: 12px;
  margin: 88px 0 36px;
}
.section-head h2 { font: 500 26px/1.2 var(--font-display); margin: 0; }
.section-head .index { font: 500 12px/1 var(--font-mono); letter-spacing: 0.14em; color: var(--ink-muted); }
.lede { color: var(--ink-muted); max-width: 62ch; margin: 0 0 32px; }
/* specimen table */
.specimen { width: 100%; border-collapse: collapse; }
.specimen th {
  font: 500 11px/1 var(--font-mono);
  letter-spacing: 0.16em;
  text-transform: uppercase;
  color: var(--ink-muted);
  text-align: left;
  padding: 12px 16px 12px 0;
  border-bottom: 1px solid var(--rule-strong);
}
.specimen td {
  font: 400 15px/1.6 var(--font-display);
  padding: 14px 16px 14px 0;
  border-bottom: 1px solid var(--rule);
  vertical-align: baseline;
}
.specimen td.num { font: 400 13px/1.6 var(--font-mono); text-align: right; font-variant-numeric: tabular-nums; white-space: nowrap; }
.specimen .spec-eyebrow { font: 500 11px/1 var(--font-mono); letter-spacing: 0.18em; color: var(--ink-muted); }
.specimen .spec-code { font: 400 14px/1.6 var(--font-mono); }
/* gallery */
.gallery { display: grid; grid-template-columns: repeat(2, 1fr); gap: 32px; }
/* inspector */
.chip-grid { display: flex; flex-wrap: wrap; gap: 12px; }
.chip {
  display: inline-flex; align-items: center; gap: 10px;
  font: 400 13px/1 var(--font-mono);
  color: var(--ink-muted);
  background: none;
  border: 1px solid var(--rule);
  padding: 10px 14px;
  cursor: pointer;
  transition: color 180ms ease, border-color 180ms ease;
}
.chip .chip-swatch { width: 14px; height: 14px; border: 1px solid var(--rule-strong); }
.chip[aria-selected="true"] { color: var(--ink); border-color: var(--rule-strong); }
.token-detail {
  display: flex; gap: 20px; align-items: center;
  border: 3px double var(--rule-strong);
  background: var(--paper-elevated);
  padding: 24px;
  margin-top: 24px;
}
.token-detail .swatches { display: flex; gap: 8px; }
.token-detail .swatches .sw { width: 48px; height: 48px; border: 1px solid var(--rule-strong); }
.token-detail h3 { font: 500 21px/1.2 var(--font-display); margin: 0 0 6px; }
.token-detail p { margin: 0 0 6px; max-width: 58ch; }
.token-detail .values { font: 400 12px/1.6 var(--font-mono); letter-spacing: 0.06em; color: var(--ink-muted); }
.token-detail .values code { font: inherit; color: var(--ink); }
/* terminal */
.terminal {
  margin: 0 0 48px;
  border: 3px double var(--rule-strong);
  outline: 1px solid var(--rule);
  outline-offset: -4px;
  background: var(--paper-elevated);
}
.terminal-head {
  display: flex; justify-content: space-between; align-items: center;
  padding: 10px 16px;
  border-bottom: 1px solid var(--rule);
  font: 500 12px/1 var(--font-mono);
  letter-spacing: 0.14em;
  color: var(--ink-muted);
}
.copy-btn {
  font: inherit; letter-spacing: inherit;
  color: var(--ink-muted);
  background: none;
  border: 1px solid var(--rule);
  padding: 6px 10px;
  cursor: pointer;
  transition: color 180ms ease;
}
.copy-btn:hover { color: var(--ink); }
.copy-btn.copied { color: var(--accent); border-color: var(--accent); }
.terminal-body { padding: 20px 24px; font: 400 14px/1.7 var(--font-mono); }
.terminal-body p { margin: 0 0 8px; overflow-wrap: anywhere; }
.terminal-body .prompt { color: var(--ink-muted); }
.terminal-body .out { color: var(--ink-muted); }
.terminal-body .ok { color: var(--accent); }
/* gates */
.gates { counter-reset: gate; list-style: none; margin: 0; padding: 0; }
.gates li {
  counter-increment: gate;
  position: relative;
  border-bottom: 1px solid var(--rule);
  padding: 14px 0 14px 56px;
}
.gates li::before {
  content: counter(gate, decimal-leading-zero);
  position: absolute; left: 0; top: 14px;
  font: 500 13px/1.6 var(--font-mono);
  color: var(--ink-muted);
}
/* colophon */
.colophon {
  margin-top: 96px;
  border-top: 1px solid var(--rule);
  padding-top: 24px;
  display: flex; justify-content: space-between; gap: 16px; flex-wrap: wrap;
  font: 400 12px/1.6 var(--font-mono);
  letter-spacing: 0.12em;
  color: var(--ink-muted);
}
@media (max-width: 900px) {
  .plate { padding: 32px 24px 56px; }
  .hero { grid-template-columns: 1fr; gap: 40px; }
  .gallery { grid-template-columns: 1fr; }
  .masthead { grid-template-columns: auto 1fr auto; }
  .masthead-eyebrow { display: none; }
  .masthead > * { padding: 0 14px; }
}
@media (prefers-reduced-motion: reduce) {
  *, *::before, *::after { transition: none !important; animation: none !important; }
  html { scroll-behavior: auto; }
}
</style>
</head>
<body>
<div class="grain" aria-hidden="true"></div>
<div class="viewport-frame" aria-hidden="true"></div>
<main class="plate">
  <header class="masthead">
    <a class="wordmark" href="#top" id="top"><b>ATHENA</b><span>HARNESS</span></a>
    <p class="eyebrow masthead-eyebrow">PRINT SHOP • INSTRUMENT PANEL • ONE INK</p>
    <nav aria-label="Sections">
      <a href="#system">SYSTEM</a>
      <a href="#plates">PLATES</a>
      <a href="#tokens">TOKENS</a>
      <a href="#craft">CRAFT</a>
    </nav>
    <button class="theme-toggle" type="button" aria-pressed="false">OBSIDIAN</button>
  </header>

  <section class="hero" id="system" aria-label="System introduction">
    <div>
      <p class="eyebrow">MYTHIC ENGRAVED ATELIER • DESIGN SYSTEM</p>
      <h1>The Engraved<br>Atelier</h1>
      <blockquote class="epigraph">
        Line is the skeleton of light; hatch by hatch, the plate remembers the hand that cut it.
      </blockquote>
      <p class="meta">REFERENCE PLATE • PARCHMENT GROUND • ZERO EXTERNAL ASSETS</p>
    </div>
    <figure class="hero-figure plate--parchment">
      @@HERO_ASTROLABE@@
      <figcaption>@@HERO_CAPTION@@</figcaption>
    </figure>
  </section>

  <section id="plates" aria-label="Engraved plates">
    <div class="section-head">
      <h2>Copperplate Plates</h2>
      <span class="index">PLATES II · V</span>
    </div>
    <p class="lede">
      Four plates cut by <code>scripts/engrave.py</code> and embedded as inline SVG, no
      external assets. Each figure dissolves into its paper swatch through a CSS mask,
      the way an engraving fades into the sheet that printed it. The obsidian plate
      carries vellum ink for dark grounds; everything else is the same warm sepia.
    </p>
    <div class="gallery">
      <figure class="plate--parchment">
        @@PLATE_ARMILLARY_SVG@@
        <figcaption>@@CAP_ARMILLARY@@</figcaption>
      </figure>
      <figure class="plate--parchment">
        @@PLATE_DORIC_SVG@@
        <figcaption>@@CAP_DORIC@@</figcaption>
      </figure>
      <figure class="plate--parchment">
        @@PLATE_OWL_SVG@@
        <figcaption>@@CAP_OWL@@</figcaption>
      </figure>
      <figure class="plate--obsidian">
        @@PLATE_ASTRO_OBS_SVG@@
        <figcaption>@@CAP_ASTRO_OBS@@</figcaption>
      </figure>
    </div>
  </section>

  <section id="tokens" aria-label="Design tokens">
    <div class="section-head">
      <h2>Token Inspector</h2>
      <span class="index">SHEET III</span>
    </div>
    <p class="lede">
      Two grounds, one accent, no pure white and no pure black anywhere on this page.
      Select a token to read its paired values and measured contrast.
    </p>
    <div class="chip-grid" role="listbox" aria-label="Design tokens" id="chip-grid"></div>
    <div class="token-detail" aria-live="polite">
      <div class="swatches">
        <span class="sw" id="sw-light" title="parchment value"></span>
        <span class="sw" id="sw-dark" title="obsidian value"></span>
      </div>
      <div>
        <h3 id="tk-name">--paper</h3>
        <p id="tk-usage">Page ground.</p>
        <p class="values" id="tk-values"></p>
        <p class="values" id="tk-contrast"></p>
      </div>
    </div>
    <noscript><p class="lede">Enable JavaScript to operate the token inspector.</p></noscript>
  </section>

  <section id="craft" aria-label="Instrument craft">
    <div class="section-head">
      <h2>Instrument Craft</h2>
      <span class="index">PLATE VI</span>
    </div>
    <p class="lede">
      The command surface is a plate too: double-ruled, mono-voiced, one accent for the
      green light. Copy the block and the engravings above regenerate on any machine
      with Python 3 installed, fully offline.
    </p>
    <figure class="terminal">
      <figcaption class="terminal-head">
        <span>ATHENA · ENGRAVE</span>
        <button class="copy-btn" type="button" id="copy-btn">COPY</button>
      </figcaption>
      <div class="terminal-body" id="term-1">
        <p class="cmd"><span class="prompt">$ </span>python engrave.py --preset astrolabe --mode parchment --output plate.svg</p>
        <p class="out">etched @@HERO_STROKES@@ strokes, @@HERO_DOTS@@ dots (mode parchment, fade radial)</p>
        <p class="cmd"><span class="prompt">$ </span>python engrave.py --preset owl-geometry --mode obsidian --output plate.png</p>
        <p class="out">wrote plate.png, 1024x1024, rgba</p>
        <p class="cmd"><span class="prompt">$ </span>athena bench --suite eval/atelier.json --k 2</p>
        <p class="ok">suite green: pass@1 0.96, pass^2 0.93, p50 14ms</p>
      </div>
    </figure>
    <ol class="gates" aria-label="Quality gates">
      <li>Zero pure white or pure black; paper and ink tokens only, everywhere.</li>
      <li>Every engraving fades into its ground through a CSS mask gradient.</li>
      <li>Uppercase mono eyebrows, letter-spaced, at most one bullet cluster per line.</li>
      <li>Exactly one accent per theme, at most three focal placements per screen.</li>
      <li>The inset 3px double printed-plate frame on the viewport and on terminal blocks.</li>
      <li>Tall ruled navigation band, vertical hairlines, quiet opacity-fade hover.</li>
    </ol>
  </section>

  <footer class="colophon">
    <span>SET IN EB GARAMOND &amp; IBM PLEX MONO</span>
    <span>NO EXTERNAL ASSETS • ONE INK • SQUARE CORNERS</span>
  </footer>
</main>

<script>
(function () {
  "use strict";
  var KEY = "mythic-theme";
  var root = document.documentElement;
  var toggle = document.querySelector(".theme-toggle");

  function applyTheme(theme) {
    root.dataset.theme = theme;
    toggle.textContent = theme === "obsidian" ? "PARCHMENT" : "OBSIDIAN";
    toggle.setAttribute("aria-pressed", String(theme === "obsidian"));
  }
  var saved = null;
  try { saved = localStorage.getItem(KEY); } catch (e) { /* storage unavailable */ }
  applyTheme(saved === "obsidian" ? "obsidian" : "parchment");
  toggle.addEventListener("click", function () {
    var next = root.dataset.theme === "obsidian" ? "parchment" : "obsidian";
    applyTheme(next);
    try { localStorage.setItem(KEY, next); } catch (e) { /* storage unavailable */ }
  });

  var TOKENS = [
    { id: "paper", label: "--paper",
      light: "#f2efe6", dark: "#16140f",
      usage: "Page ground. Aged cream paper in parchment, vellum under candlelight in obsidian.",
      contrast: "ground" },
    { id: "paper-elevated", label: "--paper-elevated",
      light: "#ebe6d8", dark: "#1e1b15",
      usage: "Raised cells, plates, inspector panels. Depth is a paper shift, never a shadow.",
      contrast: "ground" },
    { id: "ink", label: "--ink",
      light: "#16140f", dark: "#e8e2d5",
      usage: "Primary text and the engraving ink. Warm sepia-black, warm parchment-white.",
      contrast: "16.01 : 1 on parchment paper, 14.26 : 1 on obsidian paper" },
    { id: "ink-muted", label: "--ink-muted",
      light: "#5c5649", dark: "#9a9180",
      usage: "Secondary text, captions, terminal output lines.",
      contrast: "6.34 : 1 on parchment paper, 5.90 : 1 on obsidian paper" },
    { id: "rule", label: "--rule",
      light: "rgba(22, 20, 15, 0.16)", dark: "rgba(232, 226, 213, 0.16)",
      usage: "All 1px hairlines: table rows, nav dividers, plate innards.",
      contrast: "hairline, no contrast duty" },
    { id: "accent", label: "--accent",
      light: "#b0501f", dark: "#c86d3b",
      usage: "One accent per theme: Attic Terracotta light, Burnished Bronze dark. At most 3 focal placements per screen.",
      contrast: "4.55 : 1 on parchment paper, 5.00 : 1 on obsidian paper" }
  ];

  var grid = document.getElementById("chip-grid");
  var elName = document.getElementById("tk-name");
  var elUsage = document.getElementById("tk-usage");
  var elValues = document.getElementById("tk-values");
  var elContrast = document.getElementById("tk-contrast");
  var swLight = document.getElementById("sw-light");
  var swDark = document.getElementById("sw-dark");

  function show(i) {
    var t = TOKENS[i];
    elName.textContent = t.label;
    elUsage.textContent = t.usage;
    elValues.textContent = "PARCHMENT " + t.light + " • OBSIDIAN " + t.dark;
    elContrast.textContent = "CONTRAST " + t.contrast;
    swLight.style.background = t.light;
    swDark.style.background = t.dark;
    var chips = grid.children;
    for (var j = 0; j < chips.length; j++) {
      chips[j].setAttribute("aria-selected", String(j === i));
    }
  }
  TOKENS.forEach(function (t, i) {
    var b = document.createElement("button");
    b.type = "button";
    b.className = "chip";
    b.setAttribute("role", "option");
    b.setAttribute("aria-selected", "false");
    var sw = document.createElement("span");
    sw.className = "chip-swatch";
    sw.style.background = t.light;
    b.appendChild(sw);
    b.appendChild(document.createTextNode(t.label));
    b.addEventListener("click", function () { show(i); });
    grid.appendChild(b);
  });
  show(0);

  var copyBtn = document.getElementById("copy-btn");
  var term = document.getElementById("term-1");
  copyBtn.addEventListener("click", function () {
    var cmds = [];
    term.querySelectorAll(".cmd").forEach(function (p) {
      cmds.push(p.textContent.replace(/^\$\s*/, ""));
    });
    var text = cmds.join("\n");
    function done() {
      copyBtn.textContent = "COPIED";
      copyBtn.classList.add("copied");
      setTimeout(function () {
        copyBtn.textContent = "COPY";
        copyBtn.classList.remove("copied");
      }, 1200);
    }
    if (navigator.clipboard && navigator.clipboard.writeText) {
      navigator.clipboard.writeText(text).then(done, function () { fallback(text, done); });
    } else {
      fallback(text, done);
    }
    function fallback(t, cb) {
      var ta = document.createElement("textarea");
      ta.value = t;
      ta.setAttribute("readonly", "");
      ta.style.position = "fixed";
      ta.style.opacity = "0";
      document.body.appendChild(ta);
      ta.select();
      try { document.execCommand("copy"); cb(); } catch (e) { /* clipboard blocked */ }
      document.body.removeChild(ta);
    }
  });
})();
</script>
</body>
</html>
"""


def plate_svg(name, mode, size=1024, seed=7, pitch=4.0):
    plate = build_preset(name, size=size, pitch=pitch, seed=seed)
    plan = plate_to_plan(plate)
    svg = plan_to_svg_string(plan, mode=mode, fade="none", background="none",
                             label=plate.label)
    return svg, len(plan.segs), len(plan.dots)


def main():
    hero, strokes, dots = plate_svg("astrolabe", "parchment")
    gallery = [
        ("armillary", "armillary", "Armillary Sphere", "parchment", "II"),
        ("doric", "doric-grid", "Doric Proportional Grid", "parchment", "III"),
        ("owl", "owl-geometry", "Geometric Owl and Olive", "parchment", "IV"),
        ("astro_obs", "astrolabe", "Astrolabe, Obsidian Vellum", "obsidian", "V"),
    ]
    html = TEMPLATE
    html = html.replace("@@HERO_ASTROLABE@@", hero)
    html = html.replace("@@HERO_CAPTION@@",
                        f"PLATE I • ASTROLABE • {strokes + dots:,} MARKS")
    html = html.replace("@@HERO_STROKES@@", f"{strokes:,}")
    html = html.replace("@@HERO_DOTS@@", f"{dots:,}")
    for key, name, label, mode, letter in gallery:
        svg, s, d = plate_svg(name, mode)
        html = html.replace(f"@@PLATE_{key.upper()}_SVG@@", svg)
        html = html.replace(f"@@CAP_{key.upper()}@@",
                            f"PLATE {letter} • {label.upper()} • {s + d:,} MARKS")

    problems = []
    low = html.lower()
    for banned in ("#fff", "#000"):
        if banned in low:
            problems.append(f"banned hex prefix {banned} present")
    if "mask-image" not in low:
        problems.append("mask-image missing")
    if not re.search(r"border[a-z-]*\s*:\s*[^;{}]*\bdouble\b", low):
        problems.append("double-ruled border missing")
    if problems:
        for p in problems:
            print(f"build_showcase: FAIL {p}", file=sys.stderr)
        return 1
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(html, encoding="utf-8")
    print(f"wrote {OUT} ({len(html):,} chars, "
          f"{len(gallery) + 1} inline plates, self-audit clean)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
