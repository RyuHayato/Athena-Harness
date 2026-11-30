# Design Tokens: Mythic Engraved Atelier

The complete, canonical token sheet. Copy the `:root` blocks verbatim; never invent values. Two grounds exist: **Parchment** (light) and **Obsidian Vellum** (dark). Both are warm; neither contains pure white or pure black.

## 0. Principles

1. **Paper, not screens.** Surfaces are paper tones. Elevation is a paper shift (`--paper` to `--paper-elevated`), never a drop shadow.
2. **One ink, one accent.** Structure and text live in warm ink; a single terracotta/bronze accent marks at most 3 focal points per screen. Everything else is restraint.
3. **The plate frame.** Content sits inside an inset `3px double` printed-plate border, like an engraving mounted in an atlas.
4. **Hairline discipline.** Division is done with `1px` rules at 16 percent ink opacity, never with rounded cards or fills.
5. **Engraving, not illustration.** Art is line-work: hatching, ticks, rings. It must fade into the paper with a mask gradient.

## 1. Color tokens

### Parchment (light ground)

| Token | Value | Role |
| --- | --- | --- |
| `--paper` | `#f2efe6` | Page ground. Aged cream paper. |
| `--paper-elevated` | `#ebe6d8` | Raised cells, plates, inspectors. |
| `--ink` | `#16140f` | Primary text, engraving ink. Warm sepia-black. |
| `--ink-muted` | `#5c5649` | Secondary text, captions, output lines. |
| `--rule` | `rgba(22, 20, 15, 0.16)` | All 1px hairlines, table rows, nav dividers. |
| `--rule-strong` | `rgba(22, 20, 15, 0.34)` | The 3px double plate frame. |
| `--accent` | `#b0501f` | Attic Terracotta. Success marks, active states, one headline word. |

### Obsidian Vellum (dark ground)

| Token | Value | Role |
| --- | --- | --- |
| `--paper` | `#16140f` | Page ground. Vellum under candlelight. |
| `--paper-elevated` | `#1e1b15` | Raised cells, plates, inspectors. |
| `--ink` | `#e8e2d5` | Primary text, engraving ink. Warm parchment-white. |
| `--ink-muted` | `#9a9180` | Secondary text, captions. |
| `--rule` | `rgba(232, 226, 213, 0.16)` | Hairlines. |
| `--rule-strong` | `rgba(232, 226, 213, 0.34)` | Plate frame. |
| `--accent` | `#c86d3b` | Burnished Bronze. |

### Copy-paste blocks

```css
:root,
[data-theme="parchment"] {
  --paper: #f2efe6;
  --paper-elevated: #ebe6d8;
  --ink: #16140f;
  --ink-muted: #5c5649;
  --rule: rgba(22, 20, 15, 0.16);
  --rule-strong: rgba(22, 20, 15, 0.34);
  --accent: #b0501f;
  --grain-opacity: 0.035;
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
}
```

### Color law

- Never `#ffffff`, `#fff`, `#000000`, or `#000`, in any form, including overlays, shadows, and SVG stops. Use `--ink` at opacity for darkening and `--paper` for lightening.
- The accent appears at most 3 times per screen. Priority order: (1) one success/live mark, (2) one interactive affordance, (3) one typographic emphasis. Never accent body text, never accent backgrounds at full strength; use `rgba` washes of the accent below 12 percent for tints.
- Derived tones must be mixes of ink with paper, expressed as rgba of the ink channel, not new hues.

## 2. Typography

Two voices, always paired: a Renaissance old-style serif speaks, an instrument monospace measures.

### Stacks

```css
--font-display: "EB Garamond", "Cormorant Garamond", "Iowan Old Style",
  "Palatino Linotype", Palatino, Georgia, serif;
--font-mono: "IBM Plex Mono", "JetBrains Mono", "SFMono-Regular", Menlo,
  Consolas, "Liberation Mono", monospace;
```

### Scale

| Step | Size | Face | Use |
| --- | --- | --- | --- |
| `--text-eyebrow` | 11px, `+0.18em`, uppercase | mono | Eyebrow lines above headlines. |
| `--text-meta` | 12px | mono | Captions, plate numbers, table figures. |
| `--text-body-mono` | 14px | mono | Code, terminal plates, metrics. |
| `--text-body` | 17px / 1.55 | serif | Body prose. |
| `--text-h3` | 21px | serif | Sub-sections. |
| `--text-h2` | 26px | serif | Section titles. |
| `--text-h1` | 34px | serif | Page titles. |
| `--text-display` | 44px / 1.08 | serif | Hero headlines. |
| `--text-display-xl` | 64px / 1.02 | serif | Landing epics. Weight 500 max. |

### Voice rules

- Headlines: serif, weight 400 to 500, tight leading, no letter-spacing. Never bold grotesque.
- Eyebrows: `--font-mono`, 11px, uppercase, `letter-spacing: 0.18em`, color `--ink-muted`, bullet separators from ONE cluster: `OPEN SOURCE • RUST KERNEL • VERIFIED`. Never more than one bullet cluster per line.
- Pull-quotes and epigraphs: serif italic, 21 to 24px, `--ink-muted`, framed above and below by short `--rule` lines.
- Numerals in tables and metrics: mono, tabular. Units smaller and muted: `14.3 : 1`.
- No font-smoothing tricks, no text shadows, no gradient text.

## 3. Geometry and framing

- `border-radius: 0` everywhere. Square corners are the signature. No exceptions for avatars or chips; use a 1px rule border instead.
- Zero drop shadows, zero glows. Depth = `--paper-elevated` fill plus `1px solid var(--rule)`.
- All dividers: `1px solid var(--rule)`.
- **The printed-plate frame** (signature element):

```css
.plate-frame {
  border: 3px double var(--rule-strong);
  padding: 1px;              /* hairline breathing room inside the double rule */
}
```

  The viewport itself is framed: a `position: fixed; inset: 12px; pointer-events: none;` overlay carries `border: 3px double var(--rule-strong)`, and page content keeps at least 48px clearance from it.
- Terminal and command plates are double-framed: outer `3px double var(--rule-strong)` plus an inner `1px solid var(--rule)` at 3px inset (via `outline: 1px solid var(--rule); outline-offset: -4px` or a nested element).
- Spacing scale: 4, 8, 12, 16, 24, 32, 48, 64, 96. Section rhythm: 96px between major plates, 32px inside them.
- Motion: opacity and color transitions only, 140 to 220ms, `cubic-bezier(0.25, 0.1, 0.25, 1)`. No springs, no scale, no slides. Honor `prefers-reduced-motion`.

## 4. Paper grain (feTurbulence)

A fixed, pointer-events-none overlay adds print tooth. Opacity must stay at or below 0.04.

```css
.grain {
  position: fixed;
  inset: 0;
  pointer-events: none;
  opacity: var(--grain-opacity); /* <= 0.04 */
  background-image: url("data:image/svg+xml;utf8,<svg xmlns='http://www.w3.org/2000/svg' width='260' height='260'><filter id='g'><feTurbulence type='fractalNoise' baseFrequency='0.82' numOctaves='2' stitchTiles='stitch'/><feColorMatrix type='matrix' values='0 0 0 0 0.09 0 0 0 0 0.08 0 0 0 0 0.06 0 0 0 0.6 0'/></filter><rect width='260' height='260' filter='url(%23g)'/></svg>");
}
```

Swap the matrix offsets toward warm light values (0.55 to 0.60 range) for the obsidian ground so the grain reads as vellum fiber, not noise. Keep `z-index` above content but below modals; it must never intercept clicks.

## 5. Engraving art rules

- Generate plates with `scripts/engrave.py`; never paste photos, stock art, or emoji into this system.
- Ink follows the ground: parchment plates cut in `#16140f`, obsidian plates in `#e8e2d5`. A plate is single-ink; the accent never enters engravings.
- Every engraved figure fades into the page:

```css
.engraving {
  mask-image: radial-gradient(ellipse 78% 78% at 50% 44%, black 36%, transparent 76%);
  -webkit-mask-image: radial-gradient(ellipse 78% 78% at 50% 44%, black 36%, transparent 76%);
}
```

  For edge-to-edge plates use a linear fade instead (`transparent` at top and bottom 12 percent bands).
- Plates sit on their own paper swatch (a `--paper-elevated` cell with `1px solid var(--rule)`), even when embedded on the opposite theme.
- Caption every plate: mono 12px, muted, plate number first: `PLATE II • ARMILLARY • 1,204 STROKES`.

## 6. Quality gate checklist

Run all six before shipping. A single failure means the surface is not Atelier.

1. Zero pure white or pure black anywhere (`#fff`, `#ffffff`, `#000`, `#000000` included as substrings).
2. Every engraving fades seamlessly into `--paper` via `mask-image`; no hard plate edges.
3. Uppercase mono eyebrows present on every section; letter-spacing `>= 0.14em`; at most one bullet cluster per header line.
4. Exactly one accent color; at most 3 focal placements on screen.
5. The `3px double` plate frame frames the viewport and every terminal/command plate.
6. Navigation is a tall ruled band (64px or taller) with vertical `1px` hairlines and quiet opacity-fade hover (no color fills, no underlines-on-hover).
