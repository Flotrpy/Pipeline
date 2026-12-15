"""Build docs/social/launch-page.html (one self-contained copy-and-paste page)
from the post texts in docs/social/posts/*.md and figures/README.md alt text.

    python docs/social/build_page.py
"""
from __future__ import annotations

import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
POSTS = HERE / "posts"
ROOT = HERE.parents[1]
DEFAULT_IMG = "https://raw.githubusercontent.com/Flotrpy/Pipeline/claude/ecstatic-fermat-so67e0/figures"


def sections(text: str) -> list[tuple[str, str]]:
    """Split a file on <!-- label --> markers into (label, body) pairs."""
    parts = re.split(r"<!--\s*(.*?)\s*-->\n", text)
    return [(parts[i], parts[i + 1].strip()) for i in range(1, len(parts), 2)]


def dev():
    raw = (POSTS / "dev.md").read_text()
    fm, body = re.match(r"---\n(.*?)\n---\n(.*)", raw, re.S).groups()
    meta = dict(re.findall(r'^(\w+):\s*"?(.*?)"?\s*$', fm, re.M))
    full = (f'---\ntitle: "{meta["title"]}"\npublished: false\ntags: {meta["tags"]}\n'
            f'cover_image: {meta["cover_image"]}\n---\n\n{body.strip()}')
    return {"title": meta["title"], "tags": meta["tags"], "body": body.strip(), "full": full}


def alt_texts():
    rows = {}
    for line in (ROOT / "figures" / "README.md").read_text().splitlines():
        m = re.match(r"\|\s*(fig[\w-]+\.png)\s*\|\s*(.*?)\s*\|$", line)
        if m:
            rows[m.group(1)] = m.group(2)
    return [{"file": f, "alt": a} for f, a in rows.items()]


def main():
    x = [{"label": lab, "text": body} for lab, body in sections((POSTS / "x-thread.md").read_text())]
    for i, p in enumerate(x):
        m = re.search(r"attach:\s*(\S+)", p["label"])
        p["attach"] = m.group(1) if m else "none"
    hn = dict(sections((POSTS / "hackernews.md").read_text()))
    rd = dict(sections((POSTS / "reddit.md").read_text()))
    data = {
        "img": DEFAULT_IMG,
        "dev": dev(),
        "x": x,
        "bluesky": (POSTS / "bluesky.md").read_text().strip(),
        "linkedin": (POSTS / "linkedin.md").read_text().strip(),
        "hn": {"title": hn["title"], "url": hn["url"], "comment": hn["first comment"]},
        "reddit": {"sub": rd["subreddit"], "title": rd["title"], "body": rd["body"]},
        "images": alt_texts(),
    }
    payload = json.dumps(data, ensure_ascii=False).replace("</", "<\\/")
    html = (HERE / "page_template.html").read_text().replace("__DATA__", payload)
    (HERE / "launch-page.html").write_text(html)
    print("wrote", HERE / "launch-page.html", len(html), "bytes")


if __name__ == "__main__":
    main()
