#!/usr/bin/env python3
"""engrave.py: copperplate engraving generator for the Mythic Engraved Atelier.

Dual-backend, offline, zero-required-dependencies:

* Preset plates (astrolabe, armillary, doric-grid, owl-geometry) are built by
  the pure-stdlib parametric generators in svg_plates.py and rendered to
  vector SVG or RGBA PNG through a hand-rolled PNG encoder (IHDR/IDAT/IEND
  via zlib). No Pillow needed, so presets work on any machine with Python 3.
* Photo mode (--input) decodes any raster image through Pillow when it is
  installed, extracts luminance, sharpens local contrast, then lays oriented
  sinusoidal cross-hatching plus Bayer-ordered or Floyd-Steinberg stipple in
  warm ink, with a radial or linear vignette fade so overlaid foreground text
  stays fully legible. The same segment/dot plan feeds both sinks, so photo
  etchings can be written as SVG too (vector stipple files can get large;
  prefer PNG for photos).

Examples:
    python engrave.py --preset astrolabe --mode parchment --output plate.svg
    python engrave.py --preset owl-geometry --mode obsidian --output plate.png
    python engrave.py --preset armillary --fade linear --line-pitch 5 --output plate.png
    python engrave.py --input photo.jpg --fade radial --angle 32 --output plate.png
"""
import argparse
import math
import pathlib
import struct
import sys
import zlib

sys.dont_write_bytecode = True  # keep the skill tree free of __pycache__

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

from svg_plates import (INK, PAPER, PRESET_NAMES, Plan, build_preset,  # noqa: E402
                        plate_to_plan, plan_to_svg_string)

PNG_MAGIC = b"\x89PNG\r\n\x1a\n"

BAYER8 = [
    [0, 32, 8, 40, 2, 34, 10, 42],
    [48, 16, 56, 24, 50, 18, 58, 26],
    [12, 44, 4, 36, 14, 46, 6, 38],
    [60, 28, 52, 20, 62, 30, 54, 22],
    [3, 35, 11, 43, 1, 33, 9, 41],
    [51, 19, 59, 27, 49, 17, 57, 25],
    [15, 47, 7, 39, 13, 45, 5, 37],
    [63, 31, 55, 23, 61, 29, 53, 21],
]


# ---- photo pipeline (requires Pillow only for decoding) ----

def load_darkness_grid(path, box):
    """Decode an image via Pillow; return (w, h, darkness grid) or None if
    Pillow is missing. Darkness is luminance inverted and gamma-lifted."""
    try:
        from PIL import Image, ImageFilter, ImageOps
    except ImportError:
        return None
    img = Image.open(path)
    try:
        img = ImageOps.exif_transpose(img)
    except Exception:
        pass
    img = img.convert("L")
    img = ImageOps.autocontrast(img, cutoff=1)
    img = img.filter(ImageFilter.UnsharpMask(radius=2, percent=110, threshold=2))
    w0, h0 = img.size
    bw, bh = box
    scale = min(bw / w0, bh / h0)
    if scale != 1.0:
        img = img.resize((max(2, round(w0 * scale)), max(2, round(h0 * scale))),
                         Image.LANCZOS)
    w, h = img.size
    px = img.load()
    grid = [[(255 - px[x, y]) / 255.0 for x in range(w)] for y in range(h)]
    return w, h, [[d ** 1.25 for d in row] for row in grid]


def hatch_plan(grid, w, h, pitch, angle_deg):
    """Oriented sinusoidal cross-hatch: three passes (angle, +90, +45) whose
    density thresholds climb so deep shadow gets layered ink."""
    segs = []
    passes = (
        (angle_deg, pitch, 0.16, 1.0),
        (angle_deg + 90.0, pitch * 1.7, 0.40, 0.85),
        (angle_deg + 45.0, pitch * 2.8, 0.62, 0.70),
    )
    lam = max(6.0 * pitch, 30.0)
    amp = 0.16 * pitch
    cx, cy = w / 2.0, h / 2.0
    diag = math.hypot(w, h) / 2.0 + pitch

    def dark_at(x, y):
        x0 = int(x)
        y0 = int(y)
        fx = x - x0
        fy = y - y0
        x1 = x0 + 1 if x0 + 1 < w else w - 1
        y1 = y0 + 1 if y0 + 1 < h else h - 1
        top = grid[y0][x0] * (1.0 - fx) + grid[y0][x1] * fx
        bot = grid[y1][x0] * (1.0 - fx) + grid[y1][x1] * fx
        return top * (1.0 - fy) + bot * fy

    def emit_run(dx, dy, nx, ny, o, t0, t1, dmean, ascale):
        s0 = math.sin(2.0 * math.pi * t0 / lam) * amp
        s1 = math.sin(2.0 * math.pi * t1 / lam) * amp
        x0 = cx + dx * t0 + nx * (o + s0)
        y0 = cy + dy * t0 + ny * (o + s0)
        x1 = cx + dx * t1 + nx * (o + s1)
        y1 = cy + dy * t1 + ny * (o + s1)
        alpha = min(0.95, (0.10 + 0.85 * dmean) * ascale)
        width = (0.55 + 0.90 * dmean) * max(0.8, pitch / 4.0)
        segs.append((x0, y0, x1, y1, width, alpha))

    for ang, p, thresh, ascale in passes:
        ar = math.radians(ang)
        dx, dy = math.cos(ar), math.sin(ar)
        nx, ny = -dy, dx
        o = -diag
        while o <= diag:
            t = -diag
            run_t0 = None
            run_t1 = None
            run_sum = 0.0
            run_n = 0
            while t <= diag:
                sx = math.sin(2.0 * math.pi * t / lam) * amp
                x = cx + dx * t + nx * (o + sx)
                y = cy + dy * t + ny * (o + sx)
                if 0.0 <= x < w - 1 and 0.0 <= y < h - 1:
                    d = dark_at(x, y)
                else:
                    d = 0.0
                if d >= thresh:
                    if run_t0 is None:
                        run_t0 = t
                    run_t1 = t
                    run_sum += d
                    run_n += 1
                else:
                    if run_t0 is not None and (run_t1 - run_t0) >= 3.0:
                        emit_run(dx, dy, nx, ny, o, run_t0, run_t1,
                                 run_sum / run_n, ascale)
                    run_t0 = None
                    run_sum = 0.0
                    run_n = 0
                t += 1.0
            if run_t0 is not None and (run_t1 - run_t0) >= 3.0:
                emit_run(dx, dy, nx, ny, o, run_t0, run_t1, run_sum / run_n, ascale)
            o += p
    return segs


def stipple_dots(grid, w, h, step, mode):
    """Ordered Bayer or error-diffused Floyd-Steinberg stipple on a coarse grid."""
    dots = []
    if mode == "bayer":
        y = step * 0.5
        while y < h:
            iy = int(y)
            row = grid[iy]
            brow = BAYER8[iy % 8]
            x = step * 0.5
            while x < w:
                ix = int(x)
                d = row[ix]
                th = (brow[ix % 8] + 0.5) / 64.0 * 0.88
                if d > th:
                    dots.append((x, y, step * (0.10 + 0.26 * d), 0.45 + 0.45 * d))
                x += step
            y += step
        return dots
    if mode == "floyd":
        g = [row[:] for row in grid]
        y = step * 0.5
        while y < h:
            iy = int(y)
            x = step * 0.5
            while x < w:
                ix = int(x)
                old = g[iy][ix]
                new = 1.0 if old > 0.5 else 0.0
                err = old - new
                if new > 0.5:
                    dots.append((x, y, step * (0.10 + 0.24 * old), 0.50 + 0.40 * old))
                if ix + 1 < w:
                    g[iy][ix + 1] += err * 7.0 / 16.0
                if iy + 1 < h:
                    if ix > 0:
                        g[iy + 1][ix - 1] += err * 3.0 / 16.0
                    g[iy + 1][ix] += err * 5.0 / 16.0
                    if ix + 1 < w:
                        g[iy + 1][ix + 1] += err * 1.0 / 16.0
                x += step
            y += step
        return dots
    return []


# ---- pure-python rasterizer + PNG encoder ----

def _smoothstep(a, b, x):
    if x <= a:
        return 0.0
    if x >= b:
        return 1.0
    t = (x - a) / (b - a)
    return t * t * (3.0 - 2.0 * t)


def fade_multiplier(w, h, fade):
    """Per-pixel alpha multiplier (row-major), or None when fade is none."""
    if fade == "none":
        return None
    fm = [0.0] * (w * h)
    if fade == "linear":
        for y in range(h):
            v = y / max(1, h - 1)
            f = _smoothstep(0.0, 0.14, v) * (1.0 - _smoothstep(0.86, 1.0, v))
            base = y * w
            for x in range(w):
                fm[base + x] = f
    else:  # radial
        cx, cy = w * 0.5, h * 0.46
        maxd = math.hypot(w, h) * 0.5
        for y in range(h):
            base = y * w
            for x in range(w):
                t = math.hypot(x - cx, y - cy) / maxd
                fm[base + x] = 1.0 - _smoothstep(0.55, 0.98, t)
    return fm


def _stamp(cov, w, h, x, y, r, alpha):
    if r <= 0.05 or alpha <= 0.004:
        return
    aa = 0.75
    x0 = int(x - r - aa - 1)
    x1 = int(x + r + aa + 1)
    y0 = int(y - r - aa - 1)
    y1 = int(y + r + aa + 1)
    if x1 < 0 or y1 < 0 or x0 >= w or y0 >= h:
        return
    if x0 < 0:
        x0 = 0
    if y0 < 0:
        y0 = 0
    if x1 >= w:
        x1 = w - 1
    if y1 >= h:
        y1 = h - 1
    inv = 1.0 / (2.0 * aa)
    for py in range(y0, y1 + 1):
        dy = py + 0.5 - y
        rowo = py * w
        for px in range(x0, x1 + 1):
            dx = px + 0.5 - x
            d = math.sqrt(dx * dx + dy * dy)
            if d >= r + aa:
                continue
            if d <= r - aa:
                f = 1.0
            else:
                t = (r + aa - d) * inv
                f = t * t * (3.0 - 2.0 * t)
            idx = rowo + px
            v = cov[idx] + alpha * f
            cov[idx] = v if v < 1.0 else 1.0


def _draw_line(cov, w, h, x0, y0, x1, y1, width, alpha):
    length = math.hypot(x1 - x0, y1 - y0)
    if length < 1e-6:
        _stamp(cov, w, h, x0, y0, width * 0.5 + 0.25, alpha)
        return
    r = width * 0.5 + 0.25
    steps = max(2, int(length / max(0.5, r * 0.9)))
    dx = (x1 - x0) / steps
    dy = (y1 - y0) / steps
    for i in range(steps + 1):
        _stamp(cov, w, h, x0 + dx * i, y0 + dy * i, r, alpha)


def rasterize_plan(plan, mode, fade, background):
    """Render a Plan into (w, h, rgba bytearray) without any third-party code."""
    w, h = plan.w, plan.h
    cov = [0.0] * (w * h)
    for x0, y0, x1, y1, wd, al in plan.segs:
        _draw_line(cov, w, h, x0, y0, x1, y1, wd, al)
    for cx, cy, r, al in plan.dots:
        _stamp(cov, w, h, cx, cy, r, al)
    fm = fade_multiplier(w, h, fade)
    ir, ig, ib = (int(INK[mode][i:i + 2], 16) for i in (1, 3, 5))
    pr, pg, pb = (int(PAPER[mode][i:i + 2], 16) for i in (1, 3, 5))
    buf = bytearray(w * h * 4)
    for y in range(h):
        base = y * w
        for x in range(w):
            c = cov[base + x]
            if fm is not None:
                c *= fm[base + x]
                if c > 1.0:
                    c = 1.0
            j = (base + x) << 2
            if background == "paper":
                buf[j] = int(pr + (ir - pr) * c)
                buf[j + 1] = int(pg + (ig - pg) * c)
                buf[j + 2] = int(pb + (ib - pb) * c)
                buf[j + 3] = 255
            else:
                buf[j] = ir
                buf[j + 1] = ig
                buf[j + 2] = ib
                buf[j + 3] = int(c * 255)
    return w, h, buf


def write_png(path, w, h, rgba):
    """Hand-rolled PNG writer: RGBA8, filter 0 scanlines, zlib IDAT."""

    def chunk(tag, data):
        return (struct.pack(">I", len(data)) + tag + data
                + struct.pack(">I", zlib.crc32(tag + data) & 0xFFFFFFFF))

    stride = w * 4
    raw = bytearray()
    for y in range(h):
        raw.append(0)
        raw += rgba[y * stride:(y + 1) * stride]
    ihdr = struct.pack(">IIBBBBB", w, h, 8, 6, 0, 0, 0)
    data = (PNG_MAGIC + chunk(b"IHDR", ihdr)
            + chunk(b"IDAT", zlib.compress(bytes(raw), 9))
            + chunk(b"IEND", b""))
    path.write_bytes(data)


# ---- CLI ----

def build_parser():
    parser = argparse.ArgumentParser(
        prog="engrave.py",
        description="Copperplate engraving generator (presets need no Pillow; "
                    "photo mode uses Pillow when available).")
    parser.add_argument("--input", type=pathlib.Path, default=None,
                        help="photo or artwork to etch (requires Pillow)")
    parser.add_argument("--preset", choices=PRESET_NAMES, default=None,
                        help="procedural plate: astrolabe, armillary, doric-grid, owl-geometry")
    parser.add_argument("--output", type=pathlib.Path, required=True,
                        help="output path, .svg or .png")
    parser.add_argument("--mode", choices=("parchment", "obsidian"), default="parchment",
                        help="parchment: sepia ink; obsidian: vellum ink for dark grounds")
    parser.add_argument("--output-format", choices=("auto", "svg", "png"), default="auto")
    parser.add_argument("--size", type=int, default=1024,
                        help="canvas edge for presets, long-edge box for photos")
    parser.add_argument("--line-pitch", type=float, default=4.0,
                        help="hatch line spacing in px (1..64)")
    parser.add_argument("--angle", type=float, default=32.0,
                        help="primary hatch orientation in degrees")
    parser.add_argument("--fade", choices=("radial", "linear", "none"), default="radial",
                        help="vignette fade so overlaid text stays legible")
    parser.add_argument("--background", choices=("auto", "paper", "transparent"),
                        default="auto",
                        help="default: paper for parchment mode, transparent for obsidian")
    parser.add_argument("--stipple", choices=("bayer", "floyd", "none"), default="bayer",
                        help="photo-mode stipple dithering")
    parser.add_argument("--seed", type=int, default=7, help="deterministic jitter seed")
    return parser


def _write_plan(plan, args, fmt, background, label):
    if fmt == "svg":
        svg = plan_to_svg_string(plan, mode=args.mode, fade=args.fade,
                                 background=background, label=label)
        args.output.write_text(svg, encoding="utf-8")
    else:
        w, h, rgba = rasterize_plan(plan, args.mode, args.fade, background)
        write_png(args.output, w, h, rgba)
    print(f"etched {len(plan.segs)} strokes, {len(plan.dots)} dots -> {args.output} "
          f"(mode {args.mode}, fade {args.fade}, background {background})")
    return 0


def main(argv=None):
    args = build_parser().parse_args(argv)
    if (args.input is None) == (args.preset is None):
        print("engrave.py: pass exactly one of --input or --preset", file=sys.stderr)
        return 2
    fmt = args.output_format
    if fmt == "auto":
        suffix = args.output.suffix.lower()
        if suffix == ".svg":
            fmt = "svg"
        elif suffix == ".png":
            fmt = "png"
        else:
            print("engrave.py: --output must end in .svg or .png", file=sys.stderr)
            return 2
    background = args.background
    if background == "auto":
        background = "paper" if args.mode == "parchment" else "transparent"
    pitch = min(max(args.line_pitch, 1.0), 64.0)
    size = min(max(args.size, 128), 2048)

    if args.preset is not None:
        plate = build_preset(args.preset, size=size, pitch=pitch,
                             angle=args.angle, seed=args.seed)
        return _write_plan(plate_to_plan(plate), args, fmt, background, plate.label)

    grid = load_darkness_grid(args.input, (size, size))
    if grid is None:
        print("engrave.py: --input requires Pillow (pip install pillow); "
              "presets (--preset) work without it", file=sys.stderr)
        return 3
    w, h, grid = grid
    plan = Plan(w, h)
    plan.segs = hatch_plan(grid, w, h, pitch, args.angle)
    if args.stipple != "none":
        plan.dots = stipple_dots(grid, w, h, max(pitch * 1.15, 2.0), args.stipple)
    return _write_plan(plan, args, fmt, background, f"engraving of {args.input.name}")


if __name__ == "__main__":
    raise SystemExit(main())
