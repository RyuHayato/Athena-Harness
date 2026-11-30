# Component Recipes: Mythic Engraved Atelier

Copy-ready anatomy for the recurring plates. All snippets assume the token blocks from `design-tokens.md` are loaded. Every recipe ends with the gate notes it must satisfy. `examples/mythic-showcase.html` renders each of these; treat it as the executable spec.

## 1. Viewport printed-plate frame

The page is a plate pulled from the press: inset from the viewport, double-ruled.

```html
<body>
  <div class="grain" aria-hidden="true"></div>
  <div class="viewport-frame" aria-hidden="true"></div>
  <main class="plate"> ... </main>
</body>
```

```css
.viewport-frame {
  position: fixed;
  inset: 12px;
  border: 3px double var(--rule-strong);
  pointer-events: none;
  z-index: 60;
}
.plate {
  max-width: 1080px;
  margin: 0 auto;
  padding: 64px 56px 96px;
}
```

Gate notes: frame is `3px double`, inset 12px, never intercepts input; content clears it by 48px or more.

## 2. Ruled masthead band (navigation)

Tall band, cells divided by vertical hairlines, hover is a quiet opacity fade.

```html
<header class="masthead">
  <a class="wordmark" href="#top">ATHENA</a>
  <p class="eyebrow">MYTHIC ENGRAVED ATELIER • DESIGN SYSTEM</p>
  <nav aria-label="Sections">
    <a href="#system">SYSTEM</a>
    <a href="#plates">PLATES</a>
    <a href="#tokens">TOKENS</a>
    <a href="#craft">CRAFT</a>
  </nav>
  <button class="theme-toggle" type="button" aria-pressed="false">OBSIDIAN</button>
</header>
```

```css
.masthead {
  display: grid;
  grid-template-columns: auto 1fr auto auto;
  align-items: stretch;
  min-height: 84px;
  border-bottom: 1px solid var(--rule);
}
.masthead > * {
  display: flex;
  align-items: center;
  padding: 0 24px;
  border-left: 1px solid var(--rule);
}
.masthead > :first-child { border-left: 0; padding-left: 0; }
.masthead nav { gap: 24px; }
.masthead nav a,
.theme-toggle {
  font: 500 12px/1 var(--font-mono);
  letter-spacing: 0.14em;
  color: var(--ink-muted);
  text-decoration: none;
  background: none;
  border: 1px solid var(--rule);
  padding: 10px 14px;
  cursor: pointer;
  transition: color 180ms ease, opacity 180ms ease;
}
.masthead nav a:hover { color: var(--ink); }
.theme-toggle:hover { opacity: 0.72; }
```

Gate notes: band 64px or taller; vertical `1px` hairlines between cells; hover fades opacity or ink, never fills or underlines; mono uppercase links.

## 3. Hero lockup with engraved figure

Eyebrow, serif display, epigraph, meta line, and a masked engraving sharing the row.

```html
<section class="hero" id="system">
  <div class="hero-copy">
    <p class="eyebrow">PRECISION INSTRUMENTS • WARM INK • SQUARE CORNERS</p>
    <h1>The Engraved<br>Atelier</h1>
    <blockquote class="epigraph">
      Line is the skeleton of light; hatch by hatch, the plate remembers the hand that cut it.
    </blockquote>
    <p class="meta">PLATE I • PARCHMENT GROUND • ONE INK</p>
  </div>
  <figure class="engraving-cell" aria-label="Copperplate astrolabe engraving">
    <!-- inline SVG from scripts/engrave.py -->
  </figure>
</section>
```

```css
.hero { display: grid; grid-template-columns: 1.1fr 0.9fr; gap: 48px; padding-block: 96px; }
.eyebrow {
  font: 500 11px/1 var(--font-mono);
  letter-spacing: 0.18em;
  color: var(--ink-muted);
  margin-bottom: 24px;
}
.hero h1 { font: 500 64px/1.02 var(--font-display); margin: 0 0 32px; }
.epigraph {
  font: italic 400 21px/1.5 var(--font-display);
  color: var(--ink-muted);
  border-top: 1px solid var(--rule);
  border-bottom: 1px solid var(--rule);
  padding: 16px 0;
  max-width: 42ch;
}
.meta { font: 400 12px/1 var(--font-mono); letter-spacing: 0.12em; color: var(--ink-muted); margin-top: 24px; }
```

Gate notes: one bullet cluster in the eyebrow; display serif under weight 500; the engraving in the figure cell follows recipe 4.

## 4. Engraved figure with mask fade

```css
.engraving-cell {
  margin: 0;
  padding: 24px;
  background: var(--paper-elevated);
  border: 1px solid var(--rule);
}
.engraving-cell svg {
  display: block;
  width: 100%;
  height: auto;
  mask-image: radial-gradient(ellipse 78% 78% at 50% 44%, black 36%, transparent 76%);
  -webkit-mask-image: radial-gradient(ellipse 78% 78% at 50% 44%, black 36%, transparent 76%);
}
figcaption {
  font: 400 12px/1 var(--font-mono);
  letter-spacing: 0.12em;
  color: var(--ink-muted);
  margin-top: 16px;
}
```

For full-bleed plates (hero backgrounds) swap the radial mask for a linear one: `mask-image: linear-gradient(black 70%, transparent 100%)`. The fade is mandatory; a hard plate edge fails the gate.

## 5. Terminal / command plate

Double-framed command surface with a header band and copy button. No traffic-light dots.

```html
<figure class="terminal">
  <figcaption class="terminal-head">
    <span>athena • engrave</span>
    <button class="copy-btn" type="button" data-copy-target="cmd-1">COPY</button>
  </figcaption>
  <div class="terminal-body" id="cmd-1">
    <p><span class="prompt">$</span> python engrave.py --preset astrolabe --mode parchment --output plate.svg</p>
    <p class="out">etched 4,812 strokes in 0.42s (1024px, fade radial)</p>
    <p class="ok">plate written • parchment ground • one ink</p>
  </div>
</figure>
```

```css
.terminal {
  margin: 32px 0;
  border: 3px double var(--rule-strong);
  outline: 1px solid var(--rule);
  outline-offset: -4px;
  background: var(--paper-elevated);
}
.terminal-head {
  display: flex;
  justify-content: space-between;
  align-items: center;
  padding: 10px 16px;
  border-bottom: 1px solid var(--rule);
  font: 500 12px/1 var(--font-mono);
  letter-spacing: 0.14em;
  color: var(--ink-muted);
}
.copy-btn {
  font: inherit;
  letter-spacing: inherit;
  color: var(--ink-muted);
  background: none;
  border: 1px solid var(--rule);
  padding: 6px 10px;
  cursor: pointer;
}
.copy-btn:hover { color: var(--ink); }
.terminal-body { padding: 20px 24px; font: 400 14px/1.7 var(--font-mono); }
.terminal-body p { margin: 0 0 8px; }
.prompt { color: var(--ink-muted); }
.out { color: var(--ink-muted); }
.ok { color: var(--accent); }          /* accent placement 1 of 3 */
```

Copy behavior: `navigator.clipboard.writeText` on the target block, label flips to `COPIED` for 1.2s, focus ring visible.

Gate notes: outer `3px double` frame plus inner hairline; success line is the accent; header is mono uppercase; no colored window dots, no shadows.

## 6. Specimen and data tables

Ruled rows, mono figures right-aligned, no zebra fills.

```css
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
.specimen td.num { font: 400 13px/1.6 var(--font-mono); text-align: right; font-variant-numeric: tabular-nums; }
```

Gate notes: hairline row rules only; no row hover fills stronger than an opacity 0.04 ink wash; figures in mono tabular.

## 7. Token inspector

A grid of clickable token chips feeding one detail panel. Accessible by default: real `<button>`s, `aria-live` on the panel.

```html
<div class="inspector">
  <div class="chip-grid" role="listbox" aria-label="Design tokens">
    <button class="chip" role="option" aria-selected="true" data-token="paper">--paper</button>
    <button class="chip" role="option" aria-selected="false" data-token="ink">--ink</button>
    <button class="chip" role="option" aria-selected="false" data-token="accent">--accent</button>
  </div>
  <div class="token-detail" aria-live="polite">
    <span class="swatch" data-swatch></span>
    <div>
      <h3 data-token-name>--paper</h3>
      <p data-token-usage>Page ground. Aged cream paper.</p>
      <p class="meta" data-token-values>PARCHMENT #f2efe6 • OBSIDIAN #16140f</p>
    </div>
  </div>
</div>
```

```css
.chip {
  font: 400 13px/1 var(--font-mono);
  color: var(--ink-muted);
  background: none;
  border: 1px solid var(--rule);
  padding: 10px 14px;
  cursor: pointer;
}
.chip[aria-selected="true"] { color: var(--ink); border-color: var(--rule-strong); }
.token-detail {
  display: flex;
  gap: 20px;
  align-items: center;
  border: 3px double var(--rule-strong);
  background: var(--paper-elevated);
  padding: 24px;
  margin-top: 24px;
}
.swatch { width: 48px; height: 48px; border: 1px solid var(--rule-strong); }
```

Gate notes: chips are square, mono, hairline-bordered; the detail panel carries the double frame; one accent maximum here (use it on the active chip rule only if no other accent is on screen).

## 8. Theme toggle (parchment <-> obsidian)

Attribute-driven, persisted, no transition flash on load.

```css
html { color-scheme: light dark; }
body { background: var(--paper); color: var(--ink); transition: background 180ms ease, color 180ms ease; }
```

```js
const KEY = "mythic-theme";
const root = document.documentElement;
const saved = localStorage.getItem(KEY);
if (saved === "obsidian" || saved === "parchment") root.dataset.theme = saved;
document.querySelector(".theme-toggle").addEventListener("click", (e) => {
  const next = root.dataset.theme === "obsidian" ? "parchment" : "obsidian";
  root.dataset.theme = next;
  localStorage.setItem(KEY, next);
  e.currentTarget.textContent = next === "obsidian" ? "PARCHMENT" : "OBSIDIAN";
  e.currentTarget.setAttribute("aria-pressed", String(next === "obsidian"));
});
```

Gate notes: both themes use only sheet tokens; the grain overlay swaps with the theme; focus-visible outlines are `1px solid var(--accent)` with 2px offset.

## 9. Epigraph band (callout)

```css
.callout {
  border-block: 1px solid var(--rule);
  padding: 32px 0;
  font: italic 400 21px/1.5 var(--font-display);
  color: var(--ink-muted);
  max-width: 60ch;
}
```

Use for mottos, warnings stated in prose, and quotations. Never boxed with rounded corners, never tinted with accent washes heavier than 8 percent.

## 10. Footer colophon

```css
.colophon {
  margin-top: 96px;
  border-top: 1px solid var(--rule);
  padding-top: 24px;
  display: flex;
  justify-content: space-between;
  font: 400 12px/1.6 var(--font-mono);
  letter-spacing: 0.12em;
  color: var(--ink-muted);
}
```

Content pattern: left `SET IN EB GARAMOND & IBM PLEX MONO`, right `NO EXTERNAL ASSETS • ONE INK • SQUARE CORNERS`.

Gate notes: mono, muted, hairline top; this is the only acceptable place for a second bullet cluster on a page if the header used none.
