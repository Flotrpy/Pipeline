# How people usually make a new method like this public

This is the usual route for a new data-engineering method, from a solo project to
something other people can find, run and cite. Every step below is free.

## 0. Before you call it new

1. **Search for prior art.** Try Google Scholar, arXiv (cs.DB, cs.PL, cs.SE), the
   ACM Digital Library abstracts, and GitHub. Use your own words and the field's words:
   "incremental view maintenance", "homomorphism", "metamorphic testing", "black-box UDF".
   Write down what you found. The paper's Related Work section comes from this list.
2. **Say "to our knowledge"**, never "first". Reviewers and readers will look for the paper
   you missed.
3. **Ask one or two experts.** Send a short email to a professor who works on databases
   or incremental computation: three sentences, a link to the repo and the PDF, and one
   question. Not everyone replies; a specific, short email gets the best response rate.

## 1. Make the code public (the most important step)

1. Make the GitHub repository public. Check it contains a `LICENSE` (Apache-2.0 here),
   a README with a reproducible quick start, tests, and the raw results.
2. Make sure nothing private is committed: no keys, no personal data, no real company
   exports.
3. Tag a release: `git tag v0.1.0 && git push origin v0.1.0`, then create a GitHub
   Release with short notes taken from `CHANGELOG.md`.

## 2. Get a permanent, citable identifier (Zenodo, free)

1. Sign in to <https://zenodo.org> with GitHub.
2. In Zenodo's GitHub settings, switch the repository on.
3. Create a GitHub Release. Zenodo archives that snapshot and gives it a **DOI**.
4. Put the DOI badge in the README and the DOI in `CITATION.cff`.

`CITATION.cff` also makes GitHub show a "Cite this repository" button.

## 3. Publish the package (PyPI, free)

1. Create an account on <https://pypi.org> and turn on two-factor authentication.
2. Prefer **Trusted Publishing**, which publishes from a GitHub Actions workflow with no
   API token stored anywhere. Otherwise, build and upload by hand:

```bash
python -m pip install build twine
```

```bash
python -m build
```

```bash
python -m twine upload dist/*
```

The distribution name is `cleave-etl` (the name `cleave` is already taken on PyPI).
Test on <https://test.pypi.org> first.

## 4. Post the paper as a preprint

- **arXiv** (<https://arxiv.org>): the standard place for computer science preprints. The
  right category is cs.DB (Databases), with cross-lists to cs.SE or cs.PL. First-time
  submitters usually need an **endorsement** from someone who already publishes in that
  category; this is one more reason for step 0.3. arXiv wants LaTeX source
  (`paper/cleave-paper.tex` is a starting point; Overleaf is free for compiling) or a PDF.
- Without an endorsement, **OSF Preprints** or **Zenodo** (upload the PDF as a
  "Preprint") give a public, dated, citable copy immediately.

A preprint is not peer reviewed. Label it "preprint" everywhere, as the paper already does.

## 5. Peer review (optional, slower)

- **Workshops** are the usual first venue for a small systems idea. Their papers are
  short (4 to 6 pages). Look at the workshops attached to SIGMOD and VLDB (data management),
  and at those on data engineering or ML systems. Check each call for papers for fees.
  Many workshops are free to submit to, but presenting at the conference usually means
  paying for registration; ask about student fee waivers.
- **Student research competitions** (for example ACM SRC at some conferences) accept
  extended abstracts from students.
- **Science fairs:** for a high-school student, a regional ISEF-affiliated fair or the
  Regeneron Science Talent Search is a recognised way to have the work judged. Both value a
  clear hypothesis, a fair test, and an honest discussion of limits, which this project has.

## 6. Tell people

1. Write one plain post that explains the idea, shows the real numbers, and includes the
   failures (§6 of the paper). Good places: DEV Community, a personal blog, Hacker News
   ("Show HN: ..."), and relevant subreddits such as r/dataengineering. Check each
   subreddit's self-promotion rules first.
2. Link the repository, the PDF and the DOI.
3. Answer questions and file issues for the good criticism you get.

## 7. Things to know

- **Publishing the idea makes it prior art.** That is usually what you want for open
  source, because nobody can later patent the same method. In the US, public disclosure
  also starts a one-year limit on filing a patent yourself. Patents cost money, so for a
  free open-source project, publishing is the normal choice.
- **Keep the claims as strong as the evidence.** Report the configurations where it lost,
  the misclassifications, and that the test suite was self-written. Careful readers trust
  that more than a perfect chart.
- **Version everything.** When you rerun benchmarks, keep the old JSON files next to the
  new ones and say what changed, as `results/` does here.
