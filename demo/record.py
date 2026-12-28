#!/usr/bin/env python3
"""Records a real run of the demo as docs/demo.gif.

    python3 demo/record.py

Needs ffmpeg and Google Chrome (set CHROME to use another path). Every frame
goes into one page, which is captured once and cut up again by ffmpeg.
"""
import html
import os
import pathlib
import re
import subprocess
import tempfile

ROOT = pathlib.Path(__file__).resolve().parent.parent
CHROME = os.environ.get("CHROME", "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome")
FPS, COLS, WIDTH, HEIGHT = 5, 8, 660, 330
STYLES = {"1": "font-weight:bold", "2": "color:#8b949e", "31": "color:#ff7b72",
          "32": "color:#7ee787", "36": "color:#79c0ff"}


def to_html(frame):
    out, depth = [], 0
    for part in re.split(r"(\x1b\[[0-9;]*[A-Za-z])", frame):
        code = re.fullmatch(r"\x1b\[([0-9;]*)m", part)
        if code and code[1] in STYLES:
            out.append(f'<span style="{STYLES[code[1]]}">')
            depth += 1
        elif code:
            out.append("</span>" * depth)
            depth = 0
        elif not part.startswith("\x1b"):
            out.append(html.escape(part))
    return "".join(out) + "</span>" * depth


run = subprocess.run(["go", "run", "./demo"], cwd=ROOT, check=True, capture_output=True, text=True)
frames = run.stdout.split("\x1b[H")[1:]
rows = -(-len(frames) // COLS)
cells = "".join(f"<pre>{to_html(f)}</pre>" for f in frames)
page = f"""<!doctype html><meta charset="utf-8"><style>
body {{ margin: 0; background: #0d1117; display: grid; grid-template-columns: repeat({COLS}, {WIDTH}px) }}
pre {{ margin: 0; box-sizing: border-box; width: {WIDTH}px; height: {HEIGHT}px; padding: 18px; overflow: hidden;
      color: #e6edf3; font: 15px/20px Menlo, monospace }}
</style>{cells}"""

with tempfile.TemporaryDirectory() as tmp:
    tmp = pathlib.Path(tmp)
    (tmp / "page.html").write_text(page)
    subprocess.run([CHROME, "--headless", f"--user-data-dir={tmp}/profile", "--hide-scrollbars",
                    f"--window-size={COLS * WIDTH},{rows * HEIGHT}", f"--screenshot={tmp}/page.png",
                    f"file://{tmp}/page.html"], check=True, capture_output=True, timeout=60)
    subprocess.run(["ffmpeg", "-v", "error", "-y", "-i", tmp / "page.png", "-vf",
                    f"untile={COLS}x{rows},trim=end_frame={len(frames)},setpts=N/{FPS}/TB,split[a][b];"
                    "[a]palettegen=max_colors=32[p];[b][p]paletteuse=dither=none",
                    "-r", str(FPS), ROOT / "docs/demo.gif"], check=True)
print(f"docs/demo.gif: {len(frames)} frames")
