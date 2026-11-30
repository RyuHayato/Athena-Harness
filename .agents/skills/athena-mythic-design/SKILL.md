---
name: athena-mythic-design
description: "Apply the Mythic Engraved Atelier design system: Renaissance print-shop parchment, precision-instrument terminals, the inset 3px double printed-plate frame, and copperplate engraving art generated offline by scripts/engrave.py. Use when styling Athena Harness UIs, dashboards, docs, landing pages, or TUIs that need a classical engraved-atelier aesthetic."
---

# Mythic Engraved Atelier

An art-direction system that fuses a Renaissance print shop with a precision-instrument terminal: parchment grounds, warm sepia ink, copperplate hatching, ruled hairlines, and one restrained accent. Every surface reads as a printed plate pulled from an atelier press, and every command surface reads as an engraved instrument.

## When to reach for this skill

- Styling any Athena Harness surface: dashboard, eval report, memory browser, docs, marketing page, CLI/TUI.
- The user asks for a classical, engraved, mythic, print-shop, atelier, or "old instrument" aesthetic.
- The user wants to escape generic SaaS look-alikes with a complete, opinionated system.

Do not mix this system with neon SaaS gradients, rounded glass cards, or drop shadows. Those read as foreign bodies on parchment.

## Non-negotiables (the six quality gates)

1. Zero pure white or pure black. No `#ffffff`, no `#000000`, not even in errors or overlays. Paper and ink tokens only.
2. Engravings fade seamlessly into `--paper` via CSS `mask-image` gradients. A hard-edged plate image is a broken plate.
3. Uppercase mono eyebrows with letter-spacing and bullet separators: `OPEN SOURCE • RUST KERNEL • VERIFIED`.
4. Exactly one accent per theme (`#b0501f` Attic Terracotta light, `#c86d3b` Burnished Bronze dark), at most 3 focal placements per screen.
5. The inset `3px double` printed-plate frame on the viewport and on every terminal/command plate.
6. Tall ruled navigation band with vertical `1px` hairlines and quiet opacity-fade hover.

The full token sheet lives in `references/design-tokens.md`; copy-ready component code lives in `references/component-recipes.md`; `examples/mythic-showcase.html` is the executable reference plate. Open it in a browser before composing anything.

## Copperplate engraving generator

`scripts/engrave.py` etches preset plates or real photos, offline, with zero required dependencies:

```bash
python engrave.py --preset astrolabe --mode parchment --output plate.svg
python engrave.py --preset owl-geometry --mode obsidian --output plate.png
python engrave.py --preset armillary --fade linear --line-pitch 5 --output plate.png
python engrave.py --input photo.jpg --mode parchment --line-pitch 4 --angle 32 --fade radial --output plate.svg
```

- Presets: `astrolabe`, `armillary`, `doric-grid`, `owl-geometry` (pure standard library; SVG vector etchings or RGBA PNG via a built-in encoder; works on any machine with Python 3, no Pillow needed).
- Photo mode (`--input`) uses Pillow when installed: luminance extraction, local contrast, oriented sinusoidal cross-hatching, Bayer or Floyd-Steinberg stipple, radial/linear vignette fade so overlaid text stays 100 percent legible.
- Modes: `parchment` (sepia ink `#16140f` on `#f2efe6`) and `obsidian` (vellum ink `#e8e2d5` on transparent for dark grounds).
- Parametric control: `--line-pitch` hatch spacing, `--angle` hatch orientation, `--fade radial|linear|none`, `--seed` deterministic jitter.

`scripts/svg_plates.py` holds the parametric etching library (astrolabe rings, armillary sphere, Doric proportional grid, geometric owl) if you need to compose custom plates in Python.

## Working method

1. Read `references/design-tokens.md`. Pick `parchment` or `obsidian` as the session ground.
2. Compose from `references/component-recipes.md`. Never invent new colors, radii, or shadows.
3. Generate engraving art with `engrave.py` rather than sourcing photos or emoji.
4. Run the six-gate checklist against the result before declaring done.
5. Verify changes by rendering: open the HTML, or run `engrave.py` and inspect the emitted SVG/PNG. The shipped `scripts/verify_skills.py` re-checks frontmatter, generator outputs, showcase hygiene, secret-scanner cleanliness, and mirror parity.
