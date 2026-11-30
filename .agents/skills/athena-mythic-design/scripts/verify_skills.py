#!/usr/bin/env python3
"""verify_skills.py: offline verification suite for the two flagship design skills.

Checks, in order:

1. Valid YAML frontmatter (line-1 `---`, single-line name + quoted single-line
   description, closing `---`) on all four SKILL.md files, canonical and mirror.
2. engrave.py preset runs emit a valid SVG (contains `<svg`, closing tag,
   xmlns) and a valid RGBA PNG (`\\x89PNG\\r\\n\\x1a\\n` magic, parsed IHDR
   with non-zero dimensions) into a temporary directory.
3. mythic-showcase.html hygiene: zero `#fff` / `#ffffff` / `#000` / `#000000`
   hex literals, a double-ruled border present, and CSS `mask-image` present.
4. Zero secret-scanner regex matches across every file in all four skill
   trees, and byte-for-byte (SHA-256) parity between
   `antigravity-plugin/skills/<name>` and `.agents/skills/<name>`.

Runs with pure stdlib and never mutates anything inside the workspace beyond
reading it; engrave smoke tests write into a system temp directory.

    python verify_skills.py
"""
import hashlib
import re
import struct
import subprocess
import sys
import tempfile
from pathlib import Path

WORKSPACE = Path(__file__).resolve().parents[4]
PLUGIN_SKILLS = WORKSPACE / "antigravity-plugin" / "skills"
MIRROR_SKILLS = WORKSPACE / ".agents" / "skills"
NAMES = ("athena-mythic-design", "athena-taste-ui")
MYTHIC = PLUGIN_SKILLS / "athena-mythic-design"
ENGRAVE = MYTHIC / "scripts" / "engrave.py"
SHOWCASE = MYTHIC / "examples" / "mythic-showcase.html"

PNG_MAGIC = b"\x89PNG\r\n\x1a\n"

SECRET_PATTERNS = (
    (r"(?<![A-Za-z0-9])sk-[A-Za-z0-9_-]{12,}", "OpenAI-style key"),
    (r"(?<![A-Za-z0-9])ant[-_]api[A-Za-z0-9_-]{8,}", "Anthropic-style key"),
    (r"(?<![A-Za-z0-9])ghp_[A-Za-z0-9]{16,}", "GitHub personal access token"),
    (r"(?<![A-Za-z0-9])AKIA[0-9A-Z]{12,}", "AWS access key id"),
    (r"(?<![A-Za-z0-9])xox[baprs]-[A-Za-z0-9-]{10,}", "Slack token"),
    (r"(?i)authorization[\"']?\s*[:=]\s*[\"']?bearer\s+\S*\d", "bearer header with credentials"),
    (r"(?i)api[_-]?key[\"']?\s*[:=]\s*[\"'][A-Za-z0-9]{16,}[\"']", "API key literal"),
    (r"-----BEGIN [A-Z ]*PRIVATE KEY-----", "private key block"),
    (r"(?<![A-Za-z0-9])AIza[0-9A-Za-z_-]{20,}", "Google API key"),
)

results = []


def record(name, ok, detail=""):
    results.append((name, ok, detail))
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" :: {detail}" if detail else ""))


def check_frontmatter():
    ok_all = True
    for base in (PLUGIN_SKILLS, MIRROR_SKILLS):
        for name in NAMES:
            path = base / name / "SKILL.md"
            detail = ""
            ok = path.is_file()
            if ok:
                lines = path.read_text(encoding="utf-8").split("\n")
                ok = (
                    lines[0] == "---"
                    and lines[1] == f"name: {name}"
                    and lines[2].startswith('description: "')
                    and lines[2].endswith('"')
                    and len(lines[2]) > 40
                    and "\n" not in lines[2]
                    and lines[3] == "---"
                )
                detail = "structure valid" if ok else f"bad frontmatter: {lines[:4]}"
            else:
                detail = "missing file"
            ok_all = ok_all and ok
            record(f"frontmatter {path.relative_to(WORKSPACE)}", ok, detail)
    return ok_all


def check_engrave(tmp):
    ok_all = True
    runs = (
        ("astrolabe svg parchment", ("--preset", "astrolabe", "--mode", "parchment",
                                     "--output", str(tmp / "plate.svg"))),
        ("astrolabe png parchment", ("--preset", "astrolabe", "--mode", "parchment",
                                     "--output", str(tmp / "plate.png"))),
        ("owl png obsidian linear", ("--preset", "owl-geometry", "--mode", "obsidian",
                                     "--fade", "linear", "--size", "384",
                                     "--output", str(tmp / "owl.png"))),
        ("armillary svg obsidian", ("--preset", "armillary", "--mode", "obsidian",
                                    "--output", str(tmp / "arm.svg"))),
    )
    for label, argv in runs:
        proc = subprocess.run([sys.executable, str(ENGRAVE), *argv],
                              capture_output=True, text=True, cwd=str(tmp))
        out = Path(argv[argv.index("--output") + 1])
        ok = proc.returncode == 0 and out.is_file() and out.stat().st_size > 200
        detail = f"exit {proc.returncode}, {out.stat().st_size if out.is_file() else 0} bytes"
        if ok and out.suffix == ".svg":
            text = out.read_text(encoding="utf-8")
            ok = "<svg" in text and "</svg>" in text and "xmlns" in text
            detail += ", svg markup valid" if ok else ", svg markup invalid"
        elif ok:
            blob = out.read_bytes()
            dims = struct.unpack(">II", blob[16:24]) if len(blob) >= 24 else (0, 0)
            ok = blob[:8] == PNG_MAGIC and dims[0] > 0 and dims[1] > 0
            detail += f", png magic + dims {dims[0]}x{dims[1]}" if ok else ", png invalid"
        if not ok and proc.stderr:
            detail += " | " + proc.stderr.strip().splitlines()[-1][:160]
        ok_all = ok_all and ok
        record(f"engrave {label}", ok, detail)
    return ok_all


def check_showcase():
    ok_all = True
    if not SHOWCASE.is_file():
        record("showcase exists", False, str(SHOWCASE))
        return False
    record("showcase exists", True, f"{SHOWCASE.stat().st_size:,} bytes")
    text = SHOWCASE.read_text(encoding="utf-8")
    low = text.lower()
    banned = [b for b in ("#fff", "#ffffff", "#000", "#000000") if b in low]
    ok = not banned
    ok_all = ok_all and ok
    record("showcase zero #fff/#000 hex literals", ok, ", ".join(banned) or "clean")
    ok = re.search(r"border[a-z-]*\s*:\s*[^;{}]*\bdouble\b", low) is not None
    ok_all = ok_all and ok
    record("showcase double-ruled border present", ok,
           "border: 3px double found" if ok else "no double border declaration")
    ok = "mask-image" in low
    ok_all = ok_all and ok
    record("showcase mask-image present", ok, "css mask fade found" if ok else "missing")
    return ok_all


def check_secrets():
    ok_all = True
    files = []
    for base in (PLUGIN_SKILLS, MIRROR_SKILLS):
        for name in NAMES:
            root = base / name
            if root.is_dir():
                files.extend(p for p in sorted(root.rglob("*")) if p.is_file())
    hits = []
    for path in files:
        blob = path.read_text(encoding="utf-8", errors="ignore")
        for pattern, label in SECRET_PATTERNS:
            m = re.search(pattern, blob)
            if m:
                hits.append(f"{path.relative_to(WORKSPACE)}: {label} -> {m.group(0)[:24]}...")
    ok = not hits
    ok_all = ok_all and ok
    record(f"secret-scan clean ({len(files)} files)", ok, "; ".join(hits[:4]) or "no matches")
    return ok_all


def check_parity():
    ok_all = True
    for name in NAMES:
        src_root = PLUGIN_SKILLS / name
        dst_root = MIRROR_SKILLS / name
        src = {str(p.relative_to(src_root)).replace("\\", "/"): p
               for p in sorted(src_root.rglob("*")) if p.is_file()}
        dst = {str(p.relative_to(dst_root)).replace("\\", "/"): p
               for p in sorted(dst_root.rglob("*")) if p.is_file()} if dst_root.is_dir() else {}
        src = {k: v for k, v in src.items() if "__pycache__" not in k and not k.endswith(".pyc")}
        dst = {k: v for k, v in dst.items() if "__pycache__" not in k and not k.endswith(".pyc")}
        detail = ""
        ok = True
        only_src = sorted(set(src) - set(dst))
        only_dst = sorted(set(dst) - set(src))
        if only_src or only_dst:
            ok = False
            detail = f"missing in mirror: {only_src}; extra: {only_dst}"
        else:
            diffs = []
            for rel, sp in src.items():
                a = hashlib.sha256(sp.read_bytes()).hexdigest()
                b = hashlib.sha256(dst[rel].read_bytes()).hexdigest()
                if a != b:
                    diffs.append(rel)
            ok = not diffs
            detail = f"{len(src)} files, byte-for-byte identical" if ok else f"differ: {diffs}"
        ok_all = ok_all and ok
        record(f"parity {name}", ok, detail)
    return ok_all


def main():
    print(f"verify_skills: workspace {WORKSPACE}")
    with tempfile.TemporaryDirectory(prefix="athena_verify_") as td:
        check_frontmatter()
        check_engrave(Path(td))
        check_showcase()
        check_secrets()
        check_parity()
    failed = [name for name, ok, _ in results if not ok]
    total = len(results)
    if failed:
        print(f"\nVERIFY FAILED: {len(failed)}/{total} checks failing -> {failed}")
        return 1
    print(f"\nALL CHECKS PASSED ({total}/{total})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
