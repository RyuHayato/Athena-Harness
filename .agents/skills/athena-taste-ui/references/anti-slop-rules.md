# Anti-Slop Rules: the tells and their replacements

Each rule names the slop pattern, why it signals machine-averaged design, and what a studio does instead. Treat the list as a lint pass over the rendered page.

## The bans

### 1. The 3-identical-card row

**Tell:** three (or four) equal-width cards with icon, title, two lines of text, same height, same padding, centered. It is the modal average of "features section".
**Instead:** asymmetric composition. One dominant panel carrying the real story plus a ruled list or a 2+1 grid where the large cell earns its size. If items genuinely have equal weight, use a ruled table or an editorial list with hanging numerals; equal visual weight is a choice, not a default.

### 2. Purple/indigo neon SaaS gradients

**Tell:** `linear-gradient(135deg, #7c3aed, #4f46e5)` banners, buttons, or text fills; violet glow blobs behind heroes.
**Instead:** one accent, solid, traceable to a real constraint (brand, platform, or a coherent system like `athena-mythic-design`'s single terracotta). Depth comes from paper tones and hairlines, not glows. If a gradient is truly earned (data viz heat, image overlay for legibility), it must be functional and desaturated, never the brand itself.

### 3. Unstyled Inter fallback

**Tell:** `font-family: Inter, sans-serif` with no weights loaded, so everything renders in the faux-default; or Inter shipped but used for display sizes it was never cut for.
**Instead:** either ship the face properly (self-hosted subsets, declared weights, `font-display`, optical sizing, feature settings) or pick a stack with a real point of view: a characterful system stack, a serif display with a mono workhorse, or the brand face. Declare the pairing in the design note. A UI without a typographic decision is a UI without a designer.

### 4. Fake hero pills (`BETA`, `AI-POWERED`, `2.0`)

**Tell:** a rounded pill floating above the headline announcing a status nobody asked about, usually with a sparkle emoji.
**Instead:** cut it, or state something true and specific with a date or version (`public preview since March 2026`, `v2.7, breaking change log linked`). Status belongs in the header bar or footer where status lives, rendered in quiet mono, not as a badge begging for trust.

### 5. Decorative numbered eyebrows (`01 · features`)

**Tell:** section headers prefixed with ornamental ordinals and a middle dot, imitating Swiss editorial work without the grid that justifies it.
**Instead:** eyebrows carry real information: category, audience, or state (`OPEN SOURCE • RUST KERNEL • VERIFIED`). If sections truly need numbering for navigation, number them once in the nav, not as decoration above every block. Ration middle dots to at most one cluster per header line.

### 6. Em-dash prose clutter

**Tell:** every other sentence hinged on an em-dash, the punctuation fingerprint of generated copy.
**Instead:** rewrite. Use periods, commas, and colons; let sentences stand. An em-dash may survive where a speaker is genuinely interrupted; more than one per page is a smell. Same discipline for ellipses and exclamation marks.

### 7. Fake precision stats

**Tell:** `99.99% uptime`, `10x faster`, `+37% productivity` with no source, sample, or method; usually centered under a big numeral.
**Instead:** publish only numbers you can footnote (method, date, n). If the real number is not measured yet, say the qualitative truth (`fast enough for daily use, benchmarked suites in the repo`) or show the benchmark harness instead of the claim. A real `p50 14ms` beats a fake `99.99%` in credibility and in look.

### 8. Supporting cast of slop

- Gradient-outlined glassmorphism cards over blurred color blobs: replace with flat paper tones and 1px rules.
- Rounded-everything (16px+ on buttons, cards, inputs, avatars): pick one radius language, usually 0 or 2px, and keep it.
- Emoji as section icons: use a real icon set, drawn at one stroke weight, or no icons.
- Centered everything: choose an alignment system; center one hero, left-align the rest.
- Lorem ipsum left in shipped copy, dead `href="#"` CTAs, cookie-banner-styled modals mid-page: all broken promises; delete or finish.
- Carousel hero nobody clicks: replace with one strong static composition.
- Decorative chart junk (3D pie, drop-shadowed bars): data viz is hairlines, tabular numerals, and honest axes.

## Typography discipline

1. One display voice, one workhorse voice, one mono for code and metrics. Three faces maximum.
2. Load faces properly or not at all: subset, weight-declared, `font-display: swap`, measured FOUT.
3. Scale, not improvisation: a modular scale (for example 12, 14, 17, 21, 26, 34, 44, 64) committed in tokens.
4. Measure: 45 to 75 characters for body prose. Line height 1.4 to 1.6 body, 1.0 to 1.15 display.
5. Real content decides type: test headlines with the longest actual title, not "Hello world".

## Color discipline

1. One accent. It appears where the eye must land, at most 3 focal placements per screen.
2. Surfaces come from a family of near-neutrals with a shared temperature (warm parchment, cool slate); they are never pure white or pure black.
3. Semantic states (success, warning, danger) get hues that survive colorblind checks and AA contrast; verify pairs numerically, do not eyeball.
4. Tints and washes are alpha mixes of existing inks, not new hues.

## Motion discipline

1. `MOTION_INTENSITY` dial governs budget; every animated property must earn its place.
2. Transform and opacity only; layout-affecting animation is a bug.
3. Durations 140 to 240ms for UI feedback, 300 to 600ms for narrative reveals; one easing family.
4. `prefers-reduced-motion` replaces motion with opacity or nothing. Never a blank frame.
5. Nothing loops forever on a page except genuinely live data.

## Copy discipline

1. Write like the product has one responsible human: specific nouns, active verbs, no hype adjectives without receipts.
2. Buttons name the action (`Copy plate`, `Run suite`), never `Learn more` everywhere.
3. Empty states teach the next action; error states say what happened, what it means, and the way out.
4. No sentence needs an em-dash to survive. No header needs three dots to feel designed.

## The 8-point rendered audit

Run against the page or screen itself, not the source code:

1. No row of 3+ identical cards; composition is asymmetric or tabular on purpose.
2. No neon purple/indigo gradients; one accent, placed with intent.
3. Typography is a declared pairing, properly loaded, on a committed scale.
4. No fake status pills; every claim has a date, version, or footnote.
5. No decorative numbered eyebrows; dots rationed to one cluster per header.
6. Em-dashes rare; prose reads like one careful editor wrote it.
7. No fake precision stats; numbers carry method or stay qualitative.
8. Dials (`DESIGN_VARIANCE`, `MOTION_INTENSITY`, `VISUAL_DENSITY`) were declared and the result matches them.
