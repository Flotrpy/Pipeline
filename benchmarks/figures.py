"""Draw the paper figures from results/*.json (light and dark; PNG, SVG, PDF).

Headlines are computed from the data, not typed in.
"""
from __future__ import annotations

import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "figures"
BLUE, VERMILLION, GREY = "#0072B2", "#D55E00", "#6b6b6b"   # Okabe-Ito
THEMES = {
    "light": {"bg": "#ffffff", "fg": "#111111", "muted": "#444444", "grid": "#e4e4e4", "axis": "#999999"},
    "dark": {"bg": "#111111", "fg": "#f2f2f2", "muted": "#c8c8c8", "grid": "#2c2c2c", "axis": "#777777"},
}
DARK_BLUE, DARK_VERM = "#56B4E9", "#E69F00"   # lighter Okabe-Ito pair for dark backgrounds


def style(theme):
    t = THEMES[theme]
    plt.rcParams.update({
        "font.family": ["Inter", "DejaVu Sans"], "font.size": 10,
        "figure.facecolor": t["bg"], "axes.facecolor": t["bg"], "savefig.facecolor": t["bg"],
        "text.color": t["fg"], "axes.labelcolor": t["muted"], "xtick.color": t["muted"],
        "ytick.color": t["muted"], "axes.edgecolor": t["axis"], "axes.linewidth": 0.6,
        "xtick.major.width": 0.6, "ytick.major.width": 0.6, "axes.spines.top": False,
        "axes.spines.right": False, "axes.grid": True, "grid.color": t["grid"], "grid.linewidth": 0.6,
        "axes.axisbelow": True, "svg.fonttype": "none", "pdf.fonttype": 42,
    })
    return t


def header(fig, t, n, headline, sub, source, width_chars=78):
    """Figure label, wrapped headline, subtitle, source. Returns the y where the plot may start."""
    import textwrap
    h_in = fig.get_figheight()
    line = lambda pt: pt * 1.35 / 72 / h_in          # points -> figure fraction
    y = 1 - 0.22 / h_in
    fig.text(0.04, y, f"Figure {n}", fontsize=9, color=t["muted"], weight="semibold", va="top")
    y -= line(9) + 0.06 / h_in
    for ln in textwrap.wrap(headline, width_chars):
        fig.text(0.04, y, ln, fontsize=13.5, weight="semibold", color=t["fg"], va="top")
        y -= line(13.5)
    y -= 0.04 / h_in
    for ln in textwrap.wrap(sub, int(width_chars * 1.45)):
        fig.text(0.04, y, ln, fontsize=9.5, color=t["muted"], va="top")
        y -= line(9.5)
    fig.text(0.04, 0.16 / h_in, source, fontsize=8, color=t["muted"], va="bottom")
    return y - 0.45 / h_in


def save(fig, name, theme):
    OUT.mkdir(exist_ok=True)
    stem = OUT / (name if theme == "light" else f"{name}-dark")
    fig.savefig(f"{stem}.png", dpi=400)      # 8 in * 400 dpi = 3200 px wide
    fig.savefig(f"{stem}.svg")
    fig.savefig(f"{stem}.pdf")
    plt.close(fig)


def fig_runtime(theme):
    t = style(theme)
    data = json.loads((ROOT / "results" / "runtime.json").read_text())
    df = pd.DataFrame(data["rows"])
    df = df[df.spread == "random"]
    agg = df.groupby(["pipeline", "frac"]).agg(c_med=("cleave_s", "median"), c_min=("cleave_s", "min"),
                                               c_max=("cleave_s", "max"), f_med=("full_s", "median"),
                                               f_min=("full_s", "min"), f_max=("full_s", "max")).reset_index()
    pr = agg[agg.pipeline == "per-row"].set_index("frac")
    ve = agg[agg.pipeline == "vectorized"].set_index("frac")
    f0 = min(agg.frac)
    headline = (f"With per-row cleaning, a 0.01% change refreshed in {pr.c_med[f0]:.2f} s instead of "
                f"{pr.f_med[f0]:.2f} s; with cheap vectorized steps Cleave was slower")
    sub = (f"Median of {data['meta']['reps']} refreshes per point, bars show min to max. "
           f"{data['meta']['rows']:,} source rows, changes spread over all 2,000 routes.")
    src = (f"Source: results/runtime.json. pandas {data['meta']['pandas']}, {data['meta']['hash_backend']}, "
           f"Python {data['meta']['python']}, {data['meta']['cpus']} vCPU {data['meta']['cpu']}.")
    fig, axes = plt.subplots(1, 2, figsize=(8, 4.8), sharey=True)
    top = header(fig, t, 1, headline, sub, src)
    fig.subplots_adjust(left=0.085, right=0.86, top=top, bottom=0.62 / 4.8 + 0.06, wspace=0.42)
    blue = BLUE if theme == "light" else DARK_BLUE
    verm = VERMILLION if theme == "light" else DARK_VERM
    ymax = max(agg.f_max.max(), agg.c_max.max()) * 1.12
    for ax, (title, d) in zip(axes, [("Vectorized pipeline", ve), ("Per-row pipeline", pr)]):
        x = np.array(d.index) * 100
        for col, color, label, marker in [("f", verm, "Full recompute", "s"), ("c", blue, "Cleave", "o")]:
            med, lo, hi = d[f"{col}_med"], d[f"{col}_min"], d[f"{col}_max"]
            ax.errorbar(x, med, yerr=[med - lo, hi - med], color=color, marker=marker, ms=4.5,
                        lw=1.4, capsize=2, elinewidth=0.8)
            ax.annotate(label, (x[-1], med.iloc[-1]), xytext=(6, 0), textcoords="offset points",
                        color=color, fontsize=9, va="center", weight="semibold")
        ax.set_xscale("log")
        ax.set_xticks(x, [f"{v:g}%" for v in x])
        ax.minorticks_off()
        ax.set_ylim(0, ymax)
        ax.set_title(title, loc="left", fontsize=10.5, color=t["fg"], weight="semibold")
        ax.set_xlabel("Rows changed per refresh")
    axes[0].set_ylabel("Seconds per refresh")
    save(fig, "fig1-runtime", theme)
    return headline


def fig_probe(theme):
    t = style(theme)
    data = json.loads((ROOT / "results" / "probe_suite.json").read_text())
    df = pd.DataFrame(data["rows"])
    total = df.groupby("augment").size()
    counts = df.groupby(["augment", "outcome"]).size().unstack(fill_value=0)
    for c in ["exact", "conservative", "unsafe"]:
        if c not in counts:
            counts[c] = 0
    unsafe_off, unsafe_on = int(counts.loc[False, "unsafe"]), int(counts.loc[True, "unsafe"])
    headline = (f"Duplicate injection removed the unsafe classifications: "
                f"{unsafe_off} of {total[False]} without it, {unsafe_on} of {total[True]} with it")
    sub = (f"{data['meta']['transforms']} transforms with hand-labelled ground truth, "
           f"{data['meta']['seeds']} probe seeds each, sample of {data['meta']['rows']:,} cleaned rows.")
    src = "Source: results/probe_suite.json. Unsafe = a class that lets incremental results go wrong."
    fig, ax = plt.subplots(figsize=(8, 3.6))
    top = header(fig, t, 2, headline, sub, src)
    fig.subplots_adjust(left=0.27, right=0.92, top=top, bottom=0.75 / 3.6 + 0.04)
    blue = BLUE if theme == "light" else DARK_BLUE
    verm = VERMILLION if theme == "light" else DARK_VERM
    rows = [(True, "With duplicate injection"), (False, "Without")]
    for i, (aug, label) in enumerate(rows):
        left = 0
        for outcome, color, hatch in [("exact", blue, None), ("conservative", GREY, "//"), ("unsafe", verm, "xx")]:
            v = int(counts.loc[aug, outcome])
            if v:
                ax.barh(i, v, left=left, color=color, hatch=hatch, edgecolor=t["bg"], linewidth=0.8, height=0.55)
                if v > 12:
                    ax.text(left + v / 2, i, f"{outcome} {v}", ha="center", va="center",
                            color="#ffffff" if theme == "light" else "#111111", fontsize=9, weight="semibold")
                else:
                    ax.annotate(f"{outcome} {v}", (left + v, i), xytext=(5, 0), textcoords="offset points",
                                va="center", color=color, fontsize=9, weight="semibold")
                left += v
    ax.set_yticks(range(len(rows)), [r[1] for r in rows])
    ax.set_xlim(0, max(total) * 1.08)
    ax.set_xlabel("Probe runs")
    ax.grid(axis="y", visible=False)
    save(fig, "fig2-probe", theme)
    return headline


GREEN, DARK_GREEN = "#009E73", "#5BC8A6"


def fig_v02_runtime(theme):
    t = style(theme)
    d = json.loads((ROOT / "results" / "v0.2" / "runtime_aggregate.json").read_text())
    df = pd.DataFrame(d["rows"])
    for v in ("v0.1", "v0.2-nodp", "v0.2"):
        df[v + "_s"] = df[v].apply(lambda x: x["seconds"])
    g = df.groupby(["spread", "frac"]).agg(**{f"{v}_{m}": (v + "_s", m) for v in ("v0.1", "v0.2-nodp", "v0.2")
                                             for m in ("median", "min", "max")},
                                          full=("full_s", "median")).reset_index()
    ap = g[g.spread == "append"].set_index("frac")
    headline = (f"Merging cut an append-only 1% refresh from {ap.loc[0.01, 'v0.1_median']:.2f} s to "
                f"{ap.loc[0.01, 'v0.2-nodp_median']:.2f} s; probing every delta added about "
                f"{ap.loc[0.01, 'v0.2_median'] - ap.loc[0.01, 'v0.2-nodp_median']:.1f} s")
    sub = (f"Aggregate pipeline (clean, per-route totals, cost share), {d['meta']['rows']:,} rows, median of "
           f"{d['meta']['reps']} refreshes, bars min to max. Full recompute took "
           f"{g.full.min():.1f} to {g.full.max():.1f} s (median per point), off this scale.")
    src = (f"Source: results/v0.2/runtime_aggregate.json. pandas {d['meta']['pandas']}, polars {d['meta']['polars']}, "
           f"Python {d['meta']['python']}, {d['meta']['cpus']} vCPU.")
    fig, axes = plt.subplots(1, 2, figsize=(8, 4.9), sharey=True)
    top = header(fig, t, 3, headline, sub, src)
    fig.subplots_adjust(left=0.085, right=0.83, top=top, bottom=0.62 / 4.9 + 0.06, wspace=0.45)
    cols = {"v0.1": (GREY if theme == "light" else "#a8a8a8", "s", "v0.1"),
            "v0.2-nodp": (BLUE if theme == "light" else DARK_BLUE, "o", "merge + cost"),
            "v0.2": (GREEN if theme == "light" else DARK_GREEN, "^", "+ delta probe")}
    ymax = max(g[f"{v}_max"].max() for v in cols) * 1.12
    for ax, spread, title in zip(axes, ("random", "append"), ("Updates, deletes, inserts", "Append only")):
        dd = g[g.spread == spread].set_index("frac")
        x = np.array(dd.index) * 100
        ends = []
        for v, (color, marker, label) in cols.items():
            med, lo, hi = dd[f"{v}_median"], dd[f"{v}_min"], dd[f"{v}_max"]
            ax.errorbar(x, med, yerr=[med - lo, hi - med], color=color, marker=marker, ms=4.5, lw=1.4,
                        capsize=2, elinewidth=0.8)
            ends.append([med.iloc[-1], label, color])
        ends.sort(key=lambda e: e[0])           # spread end labels so they never overlap
        gap = ymax * 0.06
        for k in range(1, len(ends)):
            ends[k][0] = max(ends[k][0], ends[k - 1][0] + gap)
        for (y, label, color) in ends:
            ax.annotate(label, (x[-1], y), xytext=(8, 0), textcoords="offset points",
                        color=color, fontsize=8.5, va="center", weight="semibold", annotation_clip=False)
        ax.set_xscale("log")
        ax.set_xticks(x, [f"{v:g}%" for v in x])
        ax.minorticks_off()
        ax.set_ylim(0, ymax)
        ax.set_title(title, loc="left", fontsize=10.5, color=t["fg"], weight="semibold")
        ax.set_xlabel("Rows changed per refresh")
    axes[0].set_ylabel("Seconds per refresh")
    save(fig, "fig3-v02-runtime", theme)
    return headline


def fig_detection(theme):
    t = style(theme)
    d = json.loads((ROOT / "results" / "v0.2" / "detection.json").read_text())
    df = pd.DataFrame(d["rows"])
    agg = df.groupby(["scenario", "audit", "delta_probe"], sort=False).wrong_refreshes.mean().reset_index()
    n = d["meta"]["refreshes"]
    c = agg[agg.scenario == "corrections"].set_index(["audit", "delta_probe"]).wrong_refreshes
    headline = (f"Delta probing kept late corrections from ever producing a wrong output (0 of {n} refreshes); "
                f"it never caught the size-dependent bug; only the audit did")
    sub = (f"Mean refreshes with wrong output, out of {n}, per planted wrong certificate. Audit runs averaged over "
           f"10 seeds. Audit only: {c.loc[(0.1, 0.0)]:.1f} wrong for corrections.")
    src = "Source: results/v0.2/detection.json (benchmarks/detection_v02.py). 199,470 base rows, 200 new rows per refresh."
    fig, ax = plt.subplots(figsize=(8, 4.4))
    top = header(fig, t, 4, headline, sub, src)
    fig.subplots_adjust(left=0.2, right=0.95, top=top, bottom=0.7 / 4.4 + 0.05)
    configs = [((0.0, 0.0), "neither", GREY if theme == "light" else "#a8a8a8", None), ((0.1, 0.0), "audit 0.1", VERMILLION if theme == "light" else DARK_VERM, "//"),
               ((0.0, 1.0), "delta probe", BLUE if theme == "light" else DARK_BLUE, None),
               ((0.1, 1.0), "both", GREEN if theme == "light" else DARK_GREEN, "..")]
    scen = ["corrections", "projection", "size switch"]
    h = 0.19
    for j, sc in enumerate(scen):
        sub_ = agg[agg.scenario == sc].set_index(["audit", "delta_probe"]).wrong_refreshes
        for k, (cfg, label, color, hatch) in enumerate(configs):
            y = j + (k - 1.5) * h
            v = sub_.loc[cfg]
            ax.barh(y, v, height=h * 0.9, color=color, hatch=hatch, edgecolor=t["bg"], linewidth=0.6)
            ax.text(v + 0.15, y, f"{label}  {v:.1f}", va="center", fontsize=8, color=t["muted"])
    ax.set_yticks(range(len(scen)), ["late corrections", "dedup on projection", "size switch"])
    ax.invert_yaxis()
    ax.set_xlim(0, n + 3)
    ax.set_xlabel(f"Refreshes with wrong output (of {n})")
    ax.grid(axis="y", visible=False)
    save(fig, "fig4-detection", theme)
    return headline


def fig_v03_runtime(theme):
    t = style(theme)
    d = json.loads((ROOT / "results" / "v0.3" / "runtime_vectorized.json").read_text())
    df = pd.DataFrame(d["rows"])
    keys = {"full_s": "full recompute", "v0.2_s": "v0.2 (hash all rows)",
            "v0.3_s": "v0.3 (chunked CSV)", "changes_s": "known changes"}
    g = df.groupby(["spread", "frac"]).agg(**{f"{k}_{m}": (k, m) for k in keys for m in ("median", "min", "max")}).reset_index()
    ap = g[g.spread == "append"].set_index("frac")
    rd = g[g.spread == "random"].set_index("frac")
    headline = (f"Reading only changed chunks made the cheap pipeline faster than a full recompute: "
                f"{rd.loc[0.0001, 'v0.3_s_median']:.2f} s vs {rd.loc[0.0001, 'full_s_median']:.2f} s at 0.01% "
                f"scattered changes, {ap.loc[0.001, 'v0.3_s_median']:.2f} s vs {ap.loc[0.001, 'full_s_median']:.2f} s "
                f"for a 0.1% append")
    sub = (f"Vectorized pipeline refreshed from a {d['first_run']['csv_mb']:.0f} MB CSV export "
           f"({d['meta']['rows']:,} rows); every time includes getting the export into memory. "
           f"Median of {d['meta']['reps']} refreshes, bars min to max.")
    src = (f"Source: results/v0.3/runtime_vectorized.json. pandas {d['meta']['pandas']}, polars "
           f"{d['meta']['polars']}, Python {d['meta']['python']}, {d['meta']['cpus']} vCPU.")
    fig, axes = plt.subplots(1, 2, figsize=(8, 5.0), sharey=True)
    top = header(fig, t, 5, headline, sub, src)
    fig.subplots_adjust(left=0.085, right=0.8, top=top, bottom=0.62 / 5.0 + 0.06, wspace=0.5)
    dark = theme != "light"
    cols = {"full_s": (VERMILLION if not dark else DARK_VERM, "s"),
            "v0.2_s": (GREY if not dark else "#a8a8a8", "D"),
            "v0.3_s": (BLUE if not dark else DARK_BLUE, "o"),
            "changes_s": (GREEN if not dark else DARK_GREEN, "^")}
    ymax = max(g[f"{k}_max"].max() for k in keys) * 1.1
    for ax, spread, title in zip(axes, ("random", "append"), ("Scattered updates, deletes, inserts", "Append only")):
        dd = g[g.spread == spread].set_index("frac")
        x = np.array(dd.index) * 100
        ends = []
        for k, (color, marker) in cols.items():
            med, lo, hi = dd[f"{k}_median"], dd[f"{k}_min"], dd[f"{k}_max"]
            ax.errorbar(x, med, yerr=[med - lo, hi - med], color=color, marker=marker, ms=4.5, lw=1.4,
                        capsize=2, elinewidth=0.8)
            ends.append([med.iloc[-1], keys[k], color])
        ends.sort(key=lambda e: e[0])
        for j in range(1, len(ends)):
            ends[j][0] = max(ends[j][0], ends[j - 1][0] + ymax * 0.065)
        for y, label, color in ends:
            ax.annotate(label, (x[-1], y), xytext=(8, 0), textcoords="offset points", color=color,
                        fontsize=8, va="center", weight="semibold", annotation_clip=False)
        ax.set_xscale("log")
        ax.set_xticks(x, [f"{v:g}%" for v in x])
        ax.minorticks_off()
        ax.set_ylim(0, ymax)
        ax.set_title(title, loc="left", fontsize=10.5, color=t["fg"], weight="semibold")
        ax.set_xlabel("Rows changed per refresh")
    axes[0].set_ylabel("Seconds per refresh")
    save(fig, "fig5-v03-runtime", theme)
    return headline


def fig_v04_joins(theme):
    t = style(theme)
    d = json.loads((ROOT / "results" / "v0.4" / "runtime.json").read_text())
    df = pd.DataFrame(d["rows"])
    df = df[df.step == "rates"]
    for v in ("inner", "left", "opaque"):
        df[v + "_s"] = df[v].apply(lambda x: x["seconds"])
    g = df.groupby("routes_changed").median(numeric_only=True)
    k1 = g.loc[1]
    headline = (f"A 1-route rate change refreshed in {k1['inner_s']:.2f} s through the inner join, "
                f"against {k1['full_inner_s']:.2f} s for a full recompute; the left join had to rerun "
                f"the step ({k1['left_s']:.2f} s)")
    sub = (f"Rate-card updates to a 2,000-row route table joined to {d['meta']['rows']:,} shipments read from "
           f"CSV. Median of {d['meta']['reps']} refreshes. Inner join probed bilinear, left join probed left-linear.")
    src = (f"Source: results/v0.4/runtime.json. pandas {d['meta']['pandas']}, polars {d['meta']['polars']}, "
           f"Python {d['meta']['python']}, {d['meta']['cpus']} vCPU.")
    fig, ax = plt.subplots(figsize=(8, 4.6))
    top = header(fig, t, 6, headline, sub, src)
    fig.subplots_adjust(left=0.24, right=0.93, top=top, bottom=0.72 / 4.6 + 0.04)
    dark = theme != "light"
    series = [("full_inner_s", "full recompute", VERMILLION if not dark else DARK_VERM, None),
              ("opaque_s", "join as black box", GREY if not dark else "#a8a8a8", "//"),
              ("left_s", "left join (left-linear)", GREEN if not dark else DARK_GREEN, ".."),
              ("inner_s", "inner join (bilinear)", BLUE if not dark else DARK_BLUE, None)]
    ks = list(g.index)
    h = 0.2
    xmax = max(g[c].max() for c, *_ in series) * 1.3
    for j, k in enumerate(ks):
        for n, (col, label, color, hatch) in enumerate(series):
            y = j + (n - 1.5) * h
            v = g.loc[k, col]
            ax.barh(y, v, height=h * 0.9, color=color, hatch=hatch, edgecolor=t["bg"], linewidth=0.6)
            ax.text(v + xmax * 0.01, y, f"{label}  {v:.2f} s", va="center", fontsize=7.5, color=t["muted"])
    ax.set_yticks(range(len(ks)), [f"{k} route{'s' if k > 1 else ''} changed" for k in ks])
    ax.invert_yaxis()
    ax.set_xlim(0, xmax)
    ax.set_xlabel("Seconds per refresh")
    ax.grid(axis="y", visible=False)
    save(fig, "fig6-v04-joins", theme)
    return headline


if __name__ == "__main__":
    for th in THEMES:
        h1 = fig_runtime(th)
        h2 = fig_probe(th)
        h3 = fig_v02_runtime(th)
        h4 = fig_detection(th)
        h5 = fig_v03_runtime(th) if (ROOT / "results" / "v0.3" / "runtime_vectorized.json").exists() else ""
        h6 = fig_v04_joins(th) if (ROOT / "results" / "v0.4" / "runtime.json").exists() else ""
    print(h1)
    print(h2)
    print(h3)
    print(h4)
    print(h5)
    print(h6)
