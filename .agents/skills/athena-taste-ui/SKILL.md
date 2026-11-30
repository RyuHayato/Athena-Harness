---
name: athena-taste-ui
description: "Studio-grade anti-AI-slop art direction for frontend web UIs and terminal TUIs: brief-inference gate, quantitative design dials, hard bans on generic AI-generated tells (card rows, neon gradients, fake pills, fake stats), and Claude-Code/Kitty-grade TUI craft. Use when designing, reviewing, or un-slopping any interface."
---

# Taste UI: anti-slop art direction for web and terminal

A working method for interfaces that look art-directed by a human studio instead of averaged by a model. It has three parts: a brief-inference gate that fixes intent before pixels, quantitative dials that make taste arguable, and hard bans on the visual tells of AI slop. The companion skill `athena-mythic-design` is one full art-direction system this method can drive; here the rules are medium-agnostic.

## Section 0: Brief-inference gate (run before any pixel)

Answer in one pass, from the brief and the existing codebase, in this order:

1. **Medium:** marketing site, product/app UI, documentation, dashboard or cockpit, TUI/CLI, email?
2. **Audience and register:** who reads it, and what emotional temperature fits (institutional, editorial, playful, brutal)?
3. **Content inventory:** what copy, numbers, and images actually exist? If real data is missing, design slots that visibly look like slots (hatched, dimmed, ruled); never fabricate plausible-looking numbers.
4. **Dials:** set the three dials below and say them out loud.
5. **Constraints:** brand colors or type, platform conventions, accessibility target (WCAG AA minimum), performance budget.

State the resulting assumptions to the user in one short paragraph, then proceed. Ask a question only when the answer would move the medium or a dial by 3 or more points.

## Quantitative dials

| Dial | Range | Default | Meaning at low (1 to 3) | Meaning at high (8 to 10) |
| --- | --- | --- | --- | --- |
| `DESIGN_VARIANCE` | 1 to 10 | 8 | Utilitarian: forms, tables, admin. Symmetry, quiet scale. | Editorial: asymmetry, scale contrast, expressive type, one bold compositional idea. |
| `MOTION_INTENSITY` | 1 to 10 | 6 | Static or fades only. | Orchestrated reveals, scroll-linked motion, live data movement. Always honor `prefers-reduced-motion`. |
| `VISUAL_DENSITY` | 1 to 10 | 4 editorial, 7 cockpit/TUI | Airy, one idea per viewport. | Dense ruled grids, many live readouts, everything one keystroke away. |

Dials are commitments: write them into the PR description or design note. Changing one mid-project is a decision, not a drift.

## Hard anti-slop bans

The full rules with replacements live in `references/anti-slop-rules.md`. The ban list in one breath: 3-identical-card rows, purple/indigo neon SaaS gradients, unstyled Inter fallback, fake `BETA` or `AI-POWERED` hero pills, decorative numbered eyebrows (`01 · features`), em-dash prose clutter, fake precision stats (`99.99%`). Ration middle dots to at most one cluster per header line.

## Terminal craft

For TUIs and CLIs, `references/terminal-tui-craft.md` codifies mutable tool cards (`Ctrl+O` collapse), 24-bit TrueColor pairs that pass WCAG, Kitty keyboard-protocol modifier disambiguation, OSC-8 file links, diff gutters, and keyboard-first `/` plus `@file` pickers.

## Working method

1. Run the Section 0 gate; write the medium, register, inventory, and dials in two or three lines.
2. Choose or compose an art-direction system (existing brand, or `athena-mythic-design` when a classical engraved direction fits). One accent, one type pairing, one depth model.
3. Build against the bans list; treat it as a lint pass on the rendered page, not the source.
4. Audit before done: open the result and check the 8-point audit in `references/anti-slop-rules.md`. For TUIs, run the checklist at the end of `references/terminal-tui-craft.md`.
5. A design is finished when a skeptical senior designer would believe a studio made it on purpose: every choice traceable to the brief, the dials, or the system.
