"""Render docs/media/cleave-demo.gif: a looping terminal animation of real Cleave runs.

The script runs the actual CLI on a fresh 200,000-row demo export (probe, a first run,
a refresh after 0.1% of rows changed, and the run log), captures what the commands print,
and draws it as a typing animation. Nothing in the output is edited.

    python docs/media/make_demo_gif.py
"""
from __future__ import annotations

import os
import subprocess
import sys
import tempfile
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "docs" / "media" / "cleave-demo.gif"
PIPE = ROOT / "examples" / "pipeline_logistics.py"

BG, FG, MUTED, PROMPT = "#111111", "#e8e8e8", "#9a9a9a", "#56B4E9"   # Okabe-Ito sky blue
ACCENT = {"row": "#56B4E9", "key(route)": "#56B4E9", "key": "#56B4E9", "global": "#E69F00",
          "full": "#E69F00", "dprobe=ok": "#5BC8A6", "probed": "#9a9a9a", "chunks": "#5BC8A6"}
ALWAYS = {"dprobe=ok", "probed"}                    # tokens that only ever appear as values


def capture() -> list[tuple[str, list[str]]]:
    env = dict(os.environ, TZ="America/New_York")
    tmp = Path(tempfile.mkdtemp())
    subprocess.run([sys.executable, str(ROOT / "examples" / "make_data.py"), str(tmp / "data"), "200000"],
                   check=True, capture_output=True, env=env)
    steps = [
        ("cleave probe --pipeline pipeline.py --input day1.csv",
         ["cleave", "probe", "--pipeline", str(PIPE), "--input", "data/day1.csv"]),
        ("cleave run --pipeline pipeline.py --input day1.csv",
         ["cleave", "run", "--pipeline", str(PIPE), "--input", "data/day1.csv", "--output", "out.csv"]),
        ("# day2.csv: the next export, 0.1% of rows changed", None),
        ("cleave run --pipeline pipeline.py --input day2.csv",
         ["cleave", "run", "--pipeline", str(PIPE), "--input", "data/day2.csv", "--output", "out.csv"]),
        ("cleave log", ["cleave", "log"]),
    ]
    out = []
    for shown, cmd in steps:
        lines = []
        if cmd:
            r = subprocess.run(cmd, cwd=tmp, env=env, capture_output=True, text=True, check=True)
            lines = r.stdout.rstrip("\n").splitlines()
        out.append((shown, lines))
    return out


def draw_line(d: ImageDraw.ImageDraw, x: int, y: int, text: str, font, cw: float, color=FG) -> None:
    """Draw one line, colouring a few tokens so modes stand out."""
    i = 0
    while i < len(text):
        hit = None
        # colour a token only where it is a value: after "=", ":" or "via ", or in an
        # aligned column (two spaces before it), never inside a sentence
        value_spot = i == 0 or text[i - 1] in "=:" or text[max(0, i - 2):i] == "  " or text[max(0, i - 4):i] == "via "
        for tok, col in ACCENT.items():
            if (value_spot or tok in ALWAYS) and text.startswith(tok, i) and \
               (i + len(tok) == len(text) or not text[i + len(tok)].isalnum() or tok.endswith(")")):
                hit = (tok, col)
                break
        if text.startswith("mode=", i):
            hit = ("mode=", MUTED)
        seg, col = hit if hit else (text[i], color)
        d.text((x + i * cw, y), seg, font=font, fill=col)
        i += len(seg)


def render(steps, scale: int = 2) -> list[tuple[Image.Image, int]]:
    """Drawn at `scale`x so text stays sharp on high-density screens."""
    fs = 13 * scale
    font = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf", fs)
    bold = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSansMono-Bold.ttf", fs)
    title_font = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf", fs)
    cw = font.getlength("M")
    width_cols = max(max((len(s) for s in ls), default=0) for _, ls in steps) + 4
    lh, pad, top = 19 * scale, 22 * scale, 44 * scale
    rows = sum(1 + len(ls) + 1 for _, ls in steps)
    W, H = int(pad * 2 + cw * width_cols), top + pad + rows * lh
    screen: list[tuple[str, str]] = []          # (kind, text)
    frames = []

    def snap(ms: int, cursor: bool = False):
        im = Image.new("RGB", (W, H), BG)
        d = ImageDraw.Draw(im)
        d.text((pad, 14 * scale), "cleave: incremental ETL for black-box transforms", font=title_font, fill=MUTED)
        d.line([(pad, top - 8 * scale), (W - pad, top - 8 * scale)], fill="#2a2a2a", width=scale)
        for n, (kind, text) in enumerate(screen):
            y = top + n * lh
            if kind == "cmd":
                d.text((pad, y), "$", font=bold, fill=PROMPT)
                col = MUTED if text.startswith("#") else FG
                d.text((pad + 2 * cw, y), text, font=bold if not text.startswith("#") else font, fill=col)
            else:
                draw_line(d, pad, y, text, font, cw)
        if cursor and screen:
            kind, text = screen[-1]
            x = pad + (2 + len(text)) * cw if kind == "cmd" else pad
            d.rectangle([x, top + (len(screen) - 1) * lh + 2 * scale, x + cw - 1,
                         top + len(screen) * lh - 3 * scale], fill=FG)
        frames.append((im, ms))

    snap(700, cursor=True)
    for shown, lines in steps:
        screen.append(("cmd", ""))
        for k in range(2, len(shown) + 2, 2):
            screen[-1] = ("cmd", shown[:k])
            snap(35, cursor=True)
        snap(450, cursor=True)
        for ln in lines:
            screen.append(("out", ln))
            snap(70)
        screen.append(("out", ""))
        snap(1600 if lines else 500)
    snap(3500)
    return frames


def main():
    frames = render(capture())
    pal = frames[-1][0].convert("P", palette=Image.ADAPTIVE, colors=32)
    imgs = [f.quantize(palette=pal, dither=Image.Dither.NONE) for f, _ in frames]
    OUT.parent.mkdir(parents=True, exist_ok=True)
    imgs[0].save(OUT, save_all=True, append_images=imgs[1:], duration=[ms for _, ms in frames],
                 loop=0, optimize=True, disposal=1)
    print(f"wrote {OUT} ({OUT.stat().st_size / 1e6:.2f} MB, {len(frames)} frames, {imgs[0].size})")


if __name__ == "__main__":
    main()
