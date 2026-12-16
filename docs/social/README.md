# Launch posts

- `posts/*.md`: the post texts (source of truth). `{{IMG}}` stands for the image base URL.
- `build_page.py` + `page_template.html` build `launch-page.html`, a copy-and-paste page with
  tabs for DEV, X, Bluesky, LinkedIn, Hacker News, Reddit and image alt text.

```bash
python docs/social/build_page.py
```

Every number in the posts comes from `results/` (v0.1) or `results/v0.2/`.
