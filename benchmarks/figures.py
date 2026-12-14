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


if __name__ == "__main__":
    for th in THEMES:
        h1 = fig_runtime(th)
        h2 = fig_probe(th)
    print(h1)
    print(h2)
