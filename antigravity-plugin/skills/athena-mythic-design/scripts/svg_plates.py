#!/usr/bin/env python3
"""svg_plates.py: parametric copperplate etching generators for the Mythic Engraved Atelier.

Pure standard library (math, random, pathlib). A Plate collects stroke
primitives; flatten it into a Plan of straight segments and dots, then
serialize that plan to a standalone single-ink SVG string. engrave.py consumes
the same plans for its pure-Python PNG rasterizer, and build_showcase.py
embeds the strings inline.

Primitive tuples:
    ("line", x0, y0, x1, y1, width, alpha)
    ("polyline", points, width, alpha)               points: [(x, y), ...]
    ("circle", cx, cy, r, width, alpha)
    ("arc", cx, cy, r, a0, a1, width, alpha)         degrees, y-up polar, a1 > a0
    ("ellipse", cx, cy, rx, ry, rot, width, alpha)   full outline, rot degrees
    ("dot", cx, cy, r, alpha)                        filled

Mini CLI:
    python svg_plates.py --preset astrolabe --output plate.svg --mode parchment
"""
import math
import pathlib
import random

INK = {"parchment": "#16140f", "obsidian": "#e8e2d5"}
PAPER = {"parchment": "#f2efe6", "obsidian": "#16140f"}
PRESET_NAMES = ("astrolabe", "armillary", "doric-grid", "owl-geometry")
PRESET_LABELS = {
    "astrolabe": "astrolabe: altitude and azimuth instrument",
    "armillary": "armillary sphere: orbits of the instrument sky",
    "doric-grid": "doric order: proportional grid of the procession",
    "owl-geometry": "owl of athena: geometric construct and olive sprig",
}


def polar(cx, cy, r, deg):
    """Polar to cartesian with 0 degrees east and 90 degrees up (SVG y-down)."""
    a = math.radians(deg)
    return cx + r * math.cos(a), cy - r * math.sin(a)


def _inside(pts, x, y):
    """Even-odd point-in-polygon test."""
    inside = False
    j = len(pts) - 1
    for i in range(len(pts)):
        xi, yi = pts[i]
        xj, yj = pts[j]
        if (yi > y) != (yj > y):
            xint = xi + (y - yi) * (xj - xi) / (yj - yi)
            if x < xint:
                inside = not inside
        j = i
    return inside


def _quad_sample(p0, ctrl, p1, n):
    """Sample a quadratic bezier into n+1 points."""
    pts = []
    for i in range(n + 1):
        t = i / n
        mt = 1.0 - t
        pts.append((mt * mt * p0[0] + 2.0 * mt * t * ctrl[0] + t * t * p1[0],
                    mt * mt * p0[1] + 2.0 * mt * t * ctrl[1] + t * t * p1[1]))
    return pts


class Plate:
    """A single engraved plate: stroke primitives on a square canvas."""

    def __init__(self, size, label):
        self.size = size
        self.label = label
        self.prims = []

    def line(self, x0, y0, x1, y1, width=1.0, alpha=0.9):
        self.prims.append(("line", x0, y0, x1, y1, width, alpha))

    def polyline(self, pts, width=1.0, alpha=0.9):
        self.prims.append(("polyline", list(pts), width, alpha))

    def circle(self, cx, cy, r, width=1.0, alpha=0.9):
        self.prims.append(("circle", cx, cy, r, width, alpha))

    def arc(self, cx, cy, r, a0, a1, width=1.0, alpha=0.9):
        while a1 <= a0:
            a1 += 360.0
        self.prims.append(("arc", cx, cy, r, a0, a1, width, alpha))

    def ellipse(self, cx, cy, rx, ry, rot=0.0, width=1.0, alpha=0.9):
        self.prims.append(("ellipse", cx, cy, rx, ry, rot, width, alpha))

    def dot(self, cx, cy, r, alpha=0.9):
        self.prims.append(("dot", cx, cy, r, alpha))

    def rect_outline(self, x0, y0, x1, y1, width=1.0, alpha=0.9):
        self.polyline([(x0, y0), (x1, y0), (x1, y1), (x0, y1), (x0, y0)],
                      width=width, alpha=alpha)

    # ---- shading helpers (expand to plain lines at build time) ----

    def radial_shading(self, cx, cy, r0, r1, a0, a1, pitch, alpha=0.3, width=0.6):
        """Radial hatch lines across an annular sector, the engraved sun-shadow."""
        if a1 < a0:
            a0, a1 = a1, a0
        rmid = max((r0 + r1) * 0.5, 1e-6)
        step = max(math.degrees(pitch / rmid), 0.05)
        a = a0
        while a <= a1:
            x0, y0 = polar(cx, cy, r0, a)
            x1, y1 = polar(cx, cy, r1, a)
            self.line(x0, y0, x1, y1, width=width, alpha=alpha)
            a += step

    def hatch_polygon(self, pts, angle_deg, pitch, alpha=0.3, width=0.6):
        """Straight hatch lines clipped to a polygon by 1.2px scan sampling."""
        xs = [p[0] for p in pts]
        ys = [p[1] for p in pts]
        cx = (min(xs) + max(xs)) / 2.0
        cy = (min(ys) + max(ys)) / 2.0
        diag = math.hypot(max(xs) - min(xs), max(ys) - min(ys)) / 2.0 + pitch
        ang = math.radians(angle_deg)
        dx, dy = math.cos(ang), math.sin(ang)
        nx, ny = -dy, dx
        o = -diag
        while o <= diag:
            run = None
            t = -diag
            while t <= diag:
                x = cx + dx * t + nx * o
                y = cy + dy * t + ny * o
                if _inside(pts, x, y):
                    if run is None:
                        run = [x, y, x, y]
                    else:
                        run[2] = x
                        run[3] = y
                else:
                    if run is not None and math.hypot(run[2] - run[0], run[3] - run[1]) >= 2.0:
                        self.line(run[0], run[1], run[2], run[3], width=width, alpha=alpha)
                    run = None
                t += 1.2
            if run is not None and math.hypot(run[2] - run[0], run[3] - run[1]) >= 2.0:
                self.line(run[0], run[1], run[2], run[3], width=width, alpha=alpha)
            o += pitch

    def frame(self, margin=None):
        """Double-rule plate border with corner registration ticks."""
        s = self.size
        m = s * 0.035 if margin is None else margin
        self.rect_outline(m, m, s - m, s - m, width=s * 0.0016, alpha=0.9)
        g = s * 0.006
        self.rect_outline(m + g, m + g, s - m - g, s - m - g, width=s * 0.0006, alpha=0.6)
        t = s * 0.012
        for cx, cy, sx, sy in ((m, m, 1, 1), (s - m, m, -1, 1),
                               (m, s - m, 1, -1), (s - m, s - m, -1, -1)):
            self.line(cx, cy, cx + sx * t, cy, width=s * 0.0012, alpha=0.8)
            self.line(cx, cy, cx, cy + sy * t, width=s * 0.0012, alpha=0.8)


class Plan:
    """Flattened engraving: straight segments and filled dots on a w*h canvas."""

    def __init__(self, w, h):
        self.w = w
        self.h = h
        self.segs = []  # (x0, y0, x1, y1, width, alpha)
        self.dots = []  # (cx, cy, r, alpha)


def _ellipse_pt(cx, cy, rx, ry, rot_deg, t_deg):
    tr = math.radians(rot_deg)
    a = math.radians(t_deg)
    ex = rx * math.cos(a)
    ey = ry * math.sin(a)
    return (cx + ex * math.cos(tr) - ey * math.sin(tr),
            cy + ex * math.sin(tr) + ey * math.cos(tr))


def _flatten_prim(plan, p):
    kind = p[0]
    if kind == "line":
        _, x0, y0, x1, y1, w, a = p
        plan.segs.append((x0, y0, x1, y1, w, a))
    elif kind == "polyline":
        _, pts, w, a = p
        for i in range(len(pts) - 1):
            (x0, y0), (x1, y1) = pts[i], pts[i + 1]
            plan.segs.append((x0, y0, x1, y1, w, a))
    elif kind == "circle":
        _, cx, cy, r, w, a = p
        steps = max(10, int(2.0 * math.pi * r / 2.0))
        prev = (cx + r, cy)
        for i in range(1, steps + 1):
            cur = polar(cx, cy, r, 360.0 * i / steps)
            plan.segs.append((prev[0], prev[1], cur[0], cur[1], w, a))
            prev = cur
    elif kind == "arc":
        _, cx, cy, r, a0, a1, w, a = p
        span = a1 - a0
        steps = max(6, int(2.0 * math.pi * r * span / 360.0 / 2.0))
        prev = polar(cx, cy, r, a0)
        for i in range(1, steps + 1):
            cur = polar(cx, cy, r, a0 + span * i / steps)
            plan.segs.append((prev[0], prev[1], cur[0], cur[1], w, a))
            prev = cur
    elif kind == "ellipse":
        _, cx, cy, rx, ry, rot, w, a = p
        per = math.pi * (3.0 * (rx + ry) - math.sqrt((3.0 * rx + ry) * (rx + 3.0 * ry)))
        steps = max(12, int(per / 2.0))
        prev = _ellipse_pt(cx, cy, rx, ry, rot, 0.0)
        for i in range(1, steps + 1):
            cur = _ellipse_pt(cx, cy, rx, ry, rot, 360.0 * i / steps)
            plan.segs.append((prev[0], prev[1], cur[0], cur[1], w, a))
            prev = cur
    elif kind == "dot":
        _, cx, cy, r, a = p
        plan.dots.append((cx, cy, r, a))


def plate_to_plan(plate):
    plan = Plan(plate.size, plate.size)
    for p in plate.prims:
        _flatten_prim(plan, p)
    return plan


# ---- SVG serialization ----

def _fmt(x):
    s = f"{float(x):.2f}".rstrip("0").rstrip(".")
    return "0" if s in ("-0", "") else s


def _near(a, b, eps=0.02):
    return abs(a - b) <= eps


def _point_line_dev(x0, y0, x1, y1, px, py):
    dx, dy = x1 - x0, y1 - y0
    length = math.hypot(dx, dy)
    if length < 1e-9:
        return math.hypot(px - x0, py - y0)
    return abs((px - x0) * dy - (py - y0) * dx) / length


def plan_to_svg_string(plan, mode="parchment", fade="radial", background="none",
                       label="engraved plate"):
    """Serialize a Plan to a standalone single-ink SVG string.

    background: "none" (transparent) or "paper". fade: "radial", "linear" or
    "none"; the fade mask is an internal luminance gradient built from the
    color keywords white and black, so no pure hex literals ever appear.
    """
    w, h = plan.w, plan.h
    ink = INK[mode]
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" '
           f'width="{w}" height="{h}" role="img" aria-label="{label}">']
    out.append(f"<title>{label}</title>")
    if background == "paper":
        out.append(f'<rect width="{w}" height="{h}" fill="{PAPER[mode]}"/>')

    wrap_open = wrap_close = ""
    if fade in ("radial", "linear"):
        if fade == "radial":
            grad = ('<radialGradient id="fadeG" cx="50%" cy="46%" r="72%">'
                    '<stop offset="0.40" stop-color="white"/>'
                    '<stop offset="1" stop-color="black"/></radialGradient>')
        else:
            grad = ('<linearGradient id="fadeG" x1="0" y1="0" x2="0" y2="1">'
                    '<stop offset="0" stop-color="black"/>'
                    '<stop offset="0.18" stop-color="white"/>'
                    '<stop offset="0.82" stop-color="white"/>'
                    '<stop offset="1" stop-color="black"/></linearGradient>')
        rect = (f'<mask id="fadeM" maskUnits="userSpaceOnUse" x="0" y="0" '
                f'width="{w}" height="{h}">'
                f'<rect width="{w}" height="{h}" fill="url(#fadeG)"/></mask>')
        out.append("<defs>" + grad + rect + "</defs>")
        wrap_open, wrap_close = '<g mask="url(#fadeM)">', "</g>"
    out.append(wrap_open)

    buckets = {}
    for x0, y0, x1, y1, wd, al in plan.segs:
        key = (round(wd * 4) / 4.0, round(al * 10) / 10.0)
        buckets.setdefault(key, []).append((x0, y0, x1, y1))
    out.append(f'<g stroke="{ink}" fill="none" stroke-linecap="round">')
    for (wd, al), segs in sorted(buckets.items()):
        merged = []
        for x0, y0, x1, y1 in segs:
            if merged:
                px, py, ex, ey = merged[-1]
                if _near(ex, x0) and _near(ey, y0) and \
                        _point_line_dev(px, py, ex, ey, x1, y1) <= 0.45:
                    merged[-1] = (px, py, x1, y1)
                    continue
            merged.append((x0, y0, x1, y1))
        d = "".join(f"M{_fmt(px)} {_fmt(py)}L{_fmt(ex)} {_fmt(ey)}"
                    for px, py, ex, ey in merged)
        out.append(f'<path d="{d}" stroke-width="{_fmt(wd)}" stroke-opacity="{_fmt(al)}"/>')
    out.append("</g>")

    db = {}
    for cx, cy, r, al in plan.dots:
        rb = max(round(r * 2) / 2.0, 0.5)
        db.setdefault((rb, round(al * 10) / 10.0), []).append((cx, cy))
    out.append(f'<g fill="{ink}">')
    for (r, al), pts in sorted(db.items()):
        d = "".join(
            f"M{_fmt(x - r)} {_fmt(y)}"
            f"a{_fmt(r)} {_fmt(r)} 0 1 0 {_fmt(2 * r)} 0"
            f"a{_fmt(r)} {_fmt(r)} 0 1 0 {_fmt(-2 * r)} 0"
            for x, y in pts)
        out.append(f'<path d="{d}" fill-opacity="{_fmt(al)}"/>')
    out.append("</g>")

    out.append(wrap_close)
    out.append("</svg>")
    return "".join(out)


# ---- preset builders ----

def build_astrolabe(plate, pitch, angle, seed):
    s = plate.size
    rng = random.Random((seed ^ 0xA57A) & 0xFFFFFFFF)
    c = s * 0.47
    R = s * 0.40
    plate.frame()

    plate.circle(c, c, R, width=s * 0.002, alpha=0.95)
    plate.circle(c, c, R - s * 0.012, width=s * 0.0007, alpha=0.8)
    plate.circle(c, c, R * 0.962, width=s * 0.0006, alpha=0.6)

    for deg in range(0, 360, 2):
        if deg % 30 == 0:
            ln, wd, al = s * 0.020, s * 0.0012, 0.95
        elif deg % 10 == 0:
            ln, wd, al = s * 0.013, s * 0.0008, 0.85
        else:
            ln, wd, al = s * 0.006, s * 0.0005, 0.7
        x0, y0 = polar(c, c, R * 0.998, deg)
        x1, y1 = polar(c, c, R * 0.998 - ln, deg)
        plate.line(x0, y0, x1, y1, width=wd, alpha=al)

    plate.circle(c, c, R * 0.875, width=s * 0.0006, alpha=0.6)
    plate.circle(c, c, R * 0.958, width=s * 0.0006, alpha=0.6)
    for k in range(12):
        x0, y0 = polar(c, c, R * 0.875, k * 30)
        x1, y1 = polar(c, c, R * 0.958, k * 30)
        plate.line(x0, y0, x1, y1, width=s * 0.0009, alpha=0.85)
    for k in range(0, 12, 2):
        plate.radial_shading(c, c, R * 0.883, R * 0.95, k * 30 + 1.5, k * 30 + 28.5,
                             pitch=max(pitch * 0.9, 2.2), alpha=0.26, width=s * 0.0005)

    plate.circle(c, c, R * 0.855, width=s * 0.0014, alpha=0.9)
    for rr in (0.28, 0.44, 0.60, 0.755):
        plate.circle(c, c, R * rr, width=s * 0.0006, alpha=0.7)
    for deg in range(0, 360, 15):
        x0, y0 = polar(c, c, R * 0.10, deg)
        x1, y1 = polar(c, c, R * 0.845, deg)
        plate.line(x0, y0, x1, y1, width=s * 0.00055, alpha=0.42)

    plate.ellipse(c, c, R * 0.62, R * 0.20, rot=-18, width=s * 0.0011, alpha=0.8)
    plate.ellipse(c, c, R * 0.62, R * 0.20 - s * 0.016, rot=-18, width=s * 0.0006, alpha=0.55)

    plate.circle(c, c, R * 0.62, width=s * 0.0022, alpha=0.95)
    plate.circle(c, c, R * 0.60, width=s * 0.0006, alpha=0.6)
    for k in range(8):
        a = k * 45 + 22
        tip = polar(c, c, R * 0.705, a)
        base = polar(c, c, R * 0.615, a)
        for da in (-9, 9):
            bx, by = polar(c, c, R * 0.615, a + da)
            plate.line(bx, by, tip[0], tip[1], width=s * 0.001, alpha=0.9)
        plate.line(base[0], base[1], tip[0], tip[1], width=s * 0.002, alpha=0.95)
        plate.dot(tip[0], tip[1], s * 0.0016, alpha=0.9)

    for _ in range(12):
        a = rng.uniform(0.0, 360.0)
        rr = rng.uniform(0.30, 0.56) * R
        x, y = polar(c, c, rr, a)
        L = s * 0.014
        plate.line(x - L, y, x + L, y, width=s * 0.0008, alpha=0.85)
        plate.line(x, y - L, x, y + L, width=s * 0.0008, alpha=0.85)
        L2 = L * 0.55
        plate.line(x - L2, y - L2, x + L2, y + L2, width=s * 0.0006, alpha=0.7)
        plate.line(x - L2, y + L2, x + L2, y - L2, width=s * 0.0006, alpha=0.7)
        plate.dot(x, y, s * 0.0014, alpha=0.9)

    a_deg = -35.0
    x0, y0 = polar(c, c, R * 0.955, a_deg)
    x1, y1 = polar(c, c, R * 0.955, a_deg + 180)
    plate.line(x0, y0, x1, y1, width=s * 0.002, alpha=0.95)
    for a2 in (a_deg, a_deg + 180):
        bx, by = polar(c, c, R * 0.955, a2)
        dxp = math.cos(math.radians(a2 + 90))
        dyp = -math.sin(math.radians(a2 + 90))
        L = s * 0.010
        plate.line(bx - dxp * L, by - dyp * L, bx + dxp * L, by + dyp * L,
                   width=s * 0.0012, alpha=0.9)
    plate.dot(c, c, s * 0.011, alpha=1.0)
    plate.circle(c, c, s * 0.020, width=s * 0.001, alpha=0.9)

    plate.radial_shading(c, c, R * 0.966, R * 0.995, 150, 210,
                         pitch=max(pitch * 0.8, 2.0), alpha=0.3, width=s * 0.0005)

    cw, ch = s * 0.30, s * 0.05
    x0 = s / 2 - cw / 2
    y0 = s - s * 0.049 - ch
    plate.rect_outline(x0, y0, x0 + cw, y0 + ch, width=s * 0.001, alpha=0.85)
    plate.hatch_polygon([(x0 + 3, y0 + 3), (x0 + cw - 3, y0 + 3),
                         (x0 + cw - 3, y0 + ch - 3), (x0 + 3, y0 + ch - 3)],
                        45, max(pitch * 0.75, 2.0), alpha=0.20, width=s * 0.0005)


def build_armillary(plate, pitch, angle, seed):
    s = plate.size
    plate.frame()
    cx = s / 2
    c = s * 0.44
    R = s * 0.30
    tilt = -18.0

    plate.circle(cx, c, R, width=s * 0.002, alpha=0.95)
    plate.circle(cx, c, R - s * 0.011, width=s * 0.0007, alpha=0.7)

    t = math.radians(tilt)
    axis = (math.sin(t), -math.cos(t))

    def off(dist):
        return cx + axis[0] * dist, c + axis[1] * dist

    plate.ellipse(cx, c, R * 0.98, R * 0.24, rot=tilt + 55, width=s * 0.0006, alpha=0.35)
    plate.ellipse(cx, c, R * 0.98, R * 0.24, rot=tilt - 55, width=s * 0.0006, alpha=0.35)

    plate.ellipse(cx, c, R, R * 0.30, rot=tilt, width=s * 0.0016, alpha=0.9)
    plate.ellipse(cx, c, R, R * 0.30 - s * 0.014, rot=tilt, width=s * 0.0006, alpha=0.5)
    plate.ellipse(cx, c, R * 0.995, R * 0.295, rot=tilt + 23.4, width=s * 0.0011, alpha=0.8)
    plate.ellipse(cx, c, R * 0.995, R * 0.295 - s * 0.012, rot=tilt + 23.4,
                  width=s * 0.0005, alpha=0.45)

    for sign in (-1, 1):
        px, py = off(sign * 0.20 * R)
        plate.ellipse(px, py, R * 0.94, R * 0.20, rot=tilt, width=s * 0.0007, alpha=0.6)

    for sign in (-1, 1):
        px, py = off(sign * R)
        plate.circle(px, py, R * 0.15, width=s * 0.0009, alpha=0.85)
        fx, fy = off(sign * R * 1.16)
        plate.line(px, py, fx, fy, width=s * 0.0022, alpha=0.95)
        plate.dot(fx, fy, s * 0.008, alpha=0.95)
        plate.circle(fx, fy, s * 0.016, width=s * 0.0008, alpha=0.8)

    hy = c + R * 0.62
    plate.ellipse(cx, hy, R * 1.18, R * 0.24, rot=0, width=s * 0.0018, alpha=0.9)
    plate.ellipse(cx, hy - s * 0.012, R * 1.18, R * 0.24, rot=0, width=s * 0.0006, alpha=0.5)

    sy0 = hy + R * 0.20
    sy1 = c + R * 1.42
    plate.line(cx - s * 0.004, sy0, cx - s * 0.004, sy1, width=s * 0.003, alpha=0.9)
    plate.line(cx + s * 0.004, sy0, cx + s * 0.004, sy1, width=s * 0.001, alpha=0.6)

    pw_top, pw_bot, ph = s * 0.055, s * 0.075, s * 0.055
    ped = [(cx - pw_top, sy1), (cx + pw_top, sy1),
           (cx + pw_bot, sy1 + ph), (cx - pw_bot, sy1 + ph), (cx - pw_top, sy1)]
    plate.polyline(ped, width=s * 0.0011, alpha=0.9)
    for i in range(1, 7):
        fr = i / 7.0
        plate.line(cx - pw_top + 2 * pw_top * fr, sy1 + 2,
                   cx - pw_bot + 2 * pw_bot * fr, sy1 + ph - 2,
                   width=s * 0.0005, alpha=0.45)
    bw, bh = s * 0.10, s * 0.012
    for k in range(2):
        yb = sy1 + ph + k * bh
        half = bw * (1 + 0.15 * k)
        plate.rect_outline(cx - half, yb, cx + half, yb + bh, width=s * 0.0009, alpha=0.85)
        plate.hatch_polygon([(cx - half + 2, yb + 1.5), (cx + half - 2, yb + 1.5),
                             (cx + half - 2, yb + bh - 1.5), (cx - half + 2, yb + bh - 1.5)],
                            angle, max(pitch * 0.8, 2.0), alpha=0.22, width=s * 0.0005)

    for k in range(13):
        tt = 180 + k * 15
        ex, ey = _ellipse_pt(cx, c, R * 0.995, R * 0.295, tilt + 23.4, float(tt))
        rx, ry = ex - cx, ey - c
        rr = math.hypot(rx, ry) or 1.0
        plate.line(cx + rx / rr * (rr + s * 0.004), c + ry / rr * (rr + s * 0.004),
                   cx + rx / rr * (rr + s * 0.014), c + ry / rr * (rr + s * 0.014),
                   width=s * 0.0007, alpha=0.75)


def build_doric_grid(plate, pitch, angle, seed):
    s = plate.size
    plate.frame()
    m = s * 0.07
    x0, y0, x1, y1 = m, m, s - m, s - m

    plate.rect_outline(x0, y0, x1, y1, width=s * 0.0008, alpha=0.5)
    for fr in (0.382, 0.618):
        gx = x0 + (x1 - x0) * fr
        plate.line(gx, y0, gx, y1, width=s * 0.0005, alpha=0.32)
    for fr in (0.236, 0.5, 0.764):
        gy = y0 + (y1 - y0) * fr
        plate.line(x0, gy, x1, gy, width=s * 0.0005, alpha=0.32)

    pcx = x0 + (x1 - x0) * 0.79
    pcy = y0 + (y1 - y0) * 0.27
    lmax = (x1 - x0) * 0.145
    base = lmax / (1.618 ** 6.5)
    pts = []
    steps = 300
    for i in range(steps + 1):
        th = 6.5 * 360.0 * i / steps
        rr = base * (1.618 ** (th / 90.0))
        pts.append(polar(pcx, pcy, rr, th))
    plate.polyline(pts, width=s * 0.0009, alpha=0.8)
    for rr in (lmax * 0.4, lmax * 0.7, lmax):
        plate.circle(pcx, pcy, rr, width=s * 0.0004, alpha=0.28)

    xc = x0 + (x1 - x0) * 0.28
    colw = (x1 - x0) * 0.40
    hw_bot = colw * 0.155
    hw_top = colw * 0.132
    yground = y1 - s * 0.01
    step_h = s * 0.011
    for k in range(3):
        sw = colw * (1.30 - 0.12 * k)
        ya = yground - (k + 1) * step_h
        half = sw / 2
        plate.rect_outline(xc - half, ya, xc + half, ya + step_h, width=s * 0.0008, alpha=0.85)
        plate.hatch_polygon([(xc - half + 2, ya + 1.5), (xc + half - 2, ya + 1.5),
                             (xc + half - 2, ya + step_h - 1.5), (xc - half + 2, ya + step_h - 1.5)],
                            angle, max(pitch * 0.8, 2.2), alpha=0.20, width=s * 0.0005)

    ysb = yground - 3 * step_h
    shaft_h = s * 0.30
    yst = ysb - shaft_h
    samples = 12

    def hw_at(t):
        return hw_top + (hw_bot - hw_top) * (t ** 0.85)

    ys = [yst + shaft_h * i / samples for i in range(samples + 1)]
    for sign in (-1, 1):
        plate.polyline([(xc + sign * hw_at((yy - yst) / shaft_h), yy) for yy in ys],
                       width=s * 0.0014, alpha=0.95)
    for i in range(1, 18):
        u = i / 18.0
        al = 0.72 if i % 2 else 0.5
        plate.polyline([(xc + (u * 2 - 1) * hw_at((yy - yst) / shaft_h) * 0.88, yy) for yy in ys],
                       width=s * 0.0005, alpha=al)

    for k in range(3):
        ya = yst - (k + 1) * s * 0.006
        wad = hw_top * 2.12
        plate.rect_outline(xc - wad / 2, ya, xc + wad / 2, ya + s * 0.005,
                           width=s * 0.0007, alpha=0.85)
    yec = yst - 3 * s * 0.006
    hw_cap = colw * 0.185
    for sign in (-1, 1):
        pts = []
        for i in range(9):
            t = i / 8.0
            flare = hw_top + (hw_cap - hw_top) * math.sin(t * math.pi / 2)
            pts.append((xc + sign * flare, yec - t * s * 0.013))
        plate.polyline(pts, width=s * 0.0011, alpha=0.9)
    yab = yec - s * 0.013
    plate.rect_outline(xc - hw_cap * 1.08, yab - s * 0.010, xc + hw_cap * 1.08, yab,
                       width=s * 0.0011, alpha=0.95)

    yab_top = yab - s * 0.010
    a_w = colw * 0.56
    ya1 = yab_top - s * 0.030
    plate.rect_outline(xc - a_w / 2, ya1, xc + a_w / 2, yab_top, width=s * 0.0010, alpha=0.9)
    taenia = yab_top - s * 0.008
    plate.line(xc - a_w / 2, taenia, xc + a_w / 2, taenia, width=s * 0.0006, alpha=0.7)
    for i in range(9):
        gx = xc - a_w / 2 + (i + 0.5) * a_w / 9.0
        plate.dot(gx, (taenia + yab_top) / 2, s * 0.0032, alpha=0.8)

    yf1 = ya1 - s * 0.042
    plate.rect_outline(xc - a_w / 2, yf1, xc + a_w / 2, ya1, width=s * 0.0010, alpha=0.9)
    tg_w = a_w * 0.14
    slots = 5
    for i in range(slots):
        cx_t = xc - a_w / 2 + (i + 0.5) * a_w / slots
        plate.rect_outline(cx_t - tg_w / 2, yf1 + s * 0.004, cx_t + tg_w / 2, ya1 - s * 0.004,
                           width=s * 0.0006, alpha=0.8)
        for k in (-1, 0, 1):
            lx = cx_t + k * tg_w * 0.28
            plate.line(lx, yf1 + s * 0.006, lx, ya1 - s * 0.006, width=s * 0.0005, alpha=0.7)
        if i < slots - 1:
            mx0 = cx_t + tg_w / 2 + s * 0.004
            mx1 = xc - a_w / 2 + (i + 1.5) * a_w / slots - tg_w / 2 - s * 0.004
            plate.hatch_polygon([(mx0, yf1 + s * 0.006), (mx1, yf1 + s * 0.006),
                                 (mx1, ya1 - s * 0.006), (mx0, ya1 - s * 0.006)],
                                angle + 45, max(pitch * 0.7, 2.0), alpha=0.22, width=s * 0.0005)
            plate.dot((mx0 + mx1) / 2, (yf1 + ya1) / 2, s * 0.0035, alpha=0.7)

    yc1 = yf1 - s * 0.020
    c_w = a_w * 1.22
    plate.rect_outline(xc - c_w / 2, yc1, xc + c_w / 2, yf1, width=s * 0.0012, alpha=0.95)
    plate.hatch_polygon([(xc - a_w / 2, yf1 - s * 0.004), (xc + a_w / 2, yf1 - s * 0.004),
                         (xc + a_w / 2, yf1 - s * 0.001), (xc - a_w / 2, yf1 - s * 0.001)],
                        0, max(pitch, 2.5), alpha=0.3, width=s * 0.0005)

    plate.line(x0, yground, x1, yground, width=s * 0.0010, alpha=0.8)
    plate.hatch_polygon([(x0, yground + 2), (x1, yground + 2),
                         (x1, yground + s * 0.016), (x0, yground + s * 0.016)],
                        angle, max(pitch, 2.5), alpha=0.25, width=s * 0.0005)

    dx_ = xc + colw * 0.36
    gy_mid = yc1 + (yground - yc1) * 0.382
    plate.line(dx_, yc1 + s * 0.02, dx_, yground - s * 0.02, width=s * 0.0005, alpha=0.5)
    for yy in (yc1 + s * 0.02, gy_mid, yground - s * 0.02):
        plate.line(dx_ - s * 0.005, yy, dx_ + s * 0.005, yy, width=s * 0.0006, alpha=0.6)


def build_owl_geometry(plate, pitch, angle, seed):
    s = plate.size
    rng = random.Random((seed ^ 0x0BAD) & 0xFFFFFFFF)
    plate.frame()
    cx = s * 0.46
    cy = s * 0.50
    R = s * 0.26

    hx, hy = cx, cy - R * 0.95
    hr = R * 0.62
    plate.circle(hx, hy, hr, width=s * 0.002, alpha=0.95)
    plate.circle(hx, hy, hr * 0.965, width=s * 0.0006, alpha=0.5)
    for sign in (-1, 1):
        p1 = polar(hx, hy, hr, 90 - sign * 26)
        p2 = polar(hx, hy, hr * 1.42, 90 - sign * 40)
        p3 = polar(hx, hy, hr, 90 - sign * 14)
        plate.polyline([p1, p2, p3], width=s * 0.0012, alpha=0.9)

    plate.circle(hx, hy, hr * 0.62, width=s * 0.0008, alpha=0.6)
    for sign in (-1, 1):
        ex = hx + sign * R * 0.27
        ey = hy - R * 0.02
        plate.circle(ex, ey, R * 0.185, width=s * 0.0013, alpha=0.9)
        plate.circle(ex, ey, R * 0.105, width=s * 0.0007, alpha=0.8)
        for k in range(12):
            x0, y0 = polar(ex, ey, R * 0.108, k * 30)
            x1, y1 = polar(ex, ey, R * 0.165, k * 30)
            plate.line(x0, y0, x1, y1, width=s * 0.0006, alpha=0.75)
        plate.dot(ex, ey, R * 0.045, alpha=1.0)
        plate.arc(ex, ey, R * 0.30, 90 - sign * 68, 90 - sign * 8, width=s * 0.0014, alpha=0.9)

    bx0, bx1 = hx - R * 0.062, hx + R * 0.062
    by0, by1 = hy + R * 0.10, hy + R * 0.22
    plate.polyline([(bx0, by0), (bx1, by0), (hx, by1), (bx0, by0)],
                   width=s * 0.001, alpha=0.9)
    plate.hatch_polygon([(bx0 + 1, by0 + 1), (bx1 - 1, by0 + 1), (hx, by1 - 1)],
                        angle, max(pitch * 0.6, 1.8), alpha=0.3, width=s * 0.0005)

    tail = (cx, cy + R * 1.48)
    for sign in (-1, 1):
        a0 = polar(hx, hy, hr * 0.95, -28 if sign > 0 else 208)
        ctl = (cx + sign * R * 1.05, cy + R * 0.25)
        plate.polyline(_quad_sample(a0, ctl, tail, 14), width=s * 0.0018, alpha=0.95)

    for k, nrow in enumerate((5, 5, 4, 3)):
        rowy = hy + hr * 0.75 + k * R * 0.26
        for i in range(nrow):
            x = cx + (i - (nrow - 1) / 2.0) * R * 0.32
            plate.arc(x, rowy, R * 0.16, 180, 360, width=s * 0.0007, alpha=0.7)

    for sign in (-1, 1):
        scx = cx + sign * R * 0.24
        scy = cy - R * 0.55
        for k in range(4):
            plate.arc(scx, scy, R * (0.40 + 0.16 * k),
                      265 if sign > 0 else 190, 350 if sign > 0 else 275,
                      width=s * 0.0009, alpha=0.85 - 0.06 * k)
        plate.hatch_polygon([(cx + sign * R * 0.18, cy - R * 0.48),
                             (cx + sign * R * 1.02, cy - R * 0.18),
                             (cx + sign * R * 0.42, cy + R * 0.42)],
                            angle + sign * 12, max(pitch, 2.5), alpha=0.16, width=s * 0.0005)

    branch_y = cy + R * 1.62
    plate.polyline([(cx - R * 1.45, branch_y + R * 0.06), (cx + R * 1.85, branch_y - R * 0.04)],
                   width=s * 0.0022, alpha=0.95)
    plate.polyline([(cx - R * 1.45, branch_y + R * 0.06 + s * 0.008),
                    (cx + R * 1.85, branch_y - R * 0.04 + s * 0.008)],
                   width=s * 0.0007, alpha=0.5)
    for k in range(9):
        bx = cx - R * 1.30 + k * (R * 2.9 / 8)
        plate.line(bx, branch_y + R * 0.05, bx + R * 0.10, branch_y + R * 0.06,
                   width=s * 0.0006, alpha=0.5)
    for sign in (-1, 1):
        fx = cx + sign * R * 0.24
        for i in range(3):
            tx = fx + (i - 1) * R * 0.075
            plate.line(fx, cy + R * 1.30, tx, branch_y - R * 0.02, width=s * 0.001, alpha=0.9)
        plate.line(fx - R * 0.06, cy + R * 1.28, fx + R * 0.06, cy + R * 1.28,
                   width=s * 0.0008, alpha=0.8)

    sx0, sy0 = cx + R * 1.30, branch_y + R * 0.02
    sx1, sy1 = cx + R * 1.80, branch_y - R * 0.95
    sctl = (cx + R * 1.42, branch_y - R * 0.50)
    plate.polyline(_quad_sample((sx0, sy0), sctl, (sx1, sy1), 16),
                   width=s * 0.0011, alpha=0.9)
    for i in range(6):
        t = 0.20 + i * 0.13
        lx = (1 - t) ** 2 * sx0 + 2 * (1 - t) * t * sctl[0] + t * t * sx1
        ly = (1 - t) ** 2 * sy0 + 2 * (1 - t) * t * sctl[1] + t * t * sy1
        la = math.radians(-55 if i % 2 == 0 else -125)
        L = R * 0.30
        tipx = lx + math.cos(la) * L * 1.7
        tipy = ly + math.sin(la) * L * 1.7
        mx = (lx + tipx) / 2
        my = (ly + tipy) / 2
        perp = la + math.pi / 2
        bx_ = math.cos(perp) * L * 0.42
        by_ = math.sin(perp) * L * 0.42
        plate.polyline(_quad_sample((lx, ly), (mx + bx_, my + by_), (tipx, tipy), 8),
                       width=s * 0.0007, alpha=0.85)
        plate.polyline(_quad_sample((lx, ly), (mx - bx_, my - by_), (tipx, tipy), 8),
                       width=s * 0.0007, alpha=0.85)
        plate.line(lx, ly, tipx, tipy, width=s * 0.0004, alpha=0.5)
    for ox, oy in ((cx + R * 1.52, branch_y - R * 0.28), (cx + R * 1.68, branch_y - R * 0.44)):
        plate.circle(ox, oy, R * 0.075, width=s * 0.0008, alpha=0.85)
        plate.dot(ox + s * 0.004, oy - s * 0.004, R * 0.028, alpha=0.6)

    for _ in range(46):
        gx = cx - R * 1.35 + rng.random() * (R * 3.30)
        gy = branch_y + R * 0.02 + rng.random() * (R * 0.10)
        plate.dot(gx, gy, s * 0.0012 * (0.6 + rng.random()), alpha=0.25)

    mx, my = cx - R * 1.30, hy - R * 0.35
    plate.circle(mx, my, R * 0.30, width=s * 0.0013, alpha=0.85)
    plate.arc(mx + R * 0.10, my - R * 0.04, R * 0.27, 110, 250, width=s * 0.0009, alpha=0.6)


BUILDERS = {
    "astrolabe": build_astrolabe,
    "armillary": build_armillary,
    "doric-grid": build_doric_grid,
    "owl-geometry": build_owl_geometry,
}


def build_preset(name, size=1024, pitch=4.0, angle=32.0, seed=7):
    """Build a preset Plate. Ink color is chosen later at serialization time."""
    if name not in BUILDERS:
        raise ValueError(f"unknown preset: {name} (choose from {', '.join(PRESET_NAMES)})")
    plate = Plate(size, PRESET_LABELS[name])
    BUILDERS[name](plate, pitch, angle, seed)
    return plate


def _main(argv=None):
    import argparse
    parser = argparse.ArgumentParser(
        prog="svg_plates.py",
        description="Parametric copperplate etching generators (pure stdlib).")
    parser.add_argument("--preset", choices=PRESET_NAMES, required=True)
    parser.add_argument("--output", required=True, help="output .svg path")
    parser.add_argument("--mode", choices=("parchment", "obsidian"), default="parchment")
    parser.add_argument("--size", type=int, default=1024)
    parser.add_argument("--line-pitch", type=float, default=4.0)
    parser.add_argument("--angle", type=float, default=32.0)
    parser.add_argument("--seed", type=int, default=7)
    args = parser.parse_args(argv)
    plate = build_preset(args.preset, size=min(max(args.size, 128), 2048),
                         pitch=args.line_pitch, angle=args.angle, seed=args.seed)
    plan = plate_to_plan(plate)
    svg = plan_to_svg_string(plan, mode=args.mode, fade="radial",
                             background="paper", label=plate.label)
    pathlib.Path(args.output).write_text(svg, encoding="utf-8")
    print(f"wrote {args.output} ({len(plan.segs)} strokes, {len(plan.dots)} dots)")
    return 0


if __name__ == "__main__":
    raise SystemExit(_main())
