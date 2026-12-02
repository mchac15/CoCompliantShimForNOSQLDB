"""Figure for the branches section of the report: latency against throughput (vector PDF).

usage: branches_plots.py <sweep-final dir> <output dir>
"""
import csv, os, sys
from collections import defaultdict

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter, LogLocator, NullFormatter

ROOT, OUT = sys.argv[1], sys.argv[2]
os.makedirs(OUT, exist_ok=True)

CFGS = [("b2-onehot", "2 branches, 1 hot"), ("b4-allhot", "4 branches, all hot"),
        ("b4-onehot", "4 branches, 1 hot"), ("b6-onehot", "6 branches, 1 hot")]
NAME = {"nonspeculative-mysql@wound-wait": "nonspec",
        "speculative-mysql@wound-wait": "spec",
        "spec-fauto-anchor0-mysql@wound-wait": "adaptive"}
# same fixed colors and styles as rtt_plots.py: color follows the shim
STYLE = {
    "nonspec":  dict(color="#2a78d6", marker="o", linestyle="-",  label="non-speculative"),
    "spec":     dict(color="#eb6834", marker="s", linestyle="--", label="speculative"),
    "adaptive": dict(color="#1baf7a", marker="^", linestyle="-.", label="adaptive"),
}
ORDER = ("nonspec", "spec", "adaptive")
INK, MUTED, GRID = "#0b0b0b", "#52514e", "#e4e3df"

plt.rcParams.update({
    "font.family": "serif", "font.serif": ["DejaVu Serif"], "font.size": 8,
    "axes.edgecolor": MUTED, "axes.labelcolor": INK, "axes.linewidth": 0.6,
    "xtick.color": MUTED, "ytick.color": MUTED, "xtick.labelcolor": INK, "ytick.labelcolor": INK,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.5,
    "axes.spines.top": False, "axes.spines.right": False,
    "lines.linewidth": 1.4, "lines.markersize": 4.5,
    "legend.frameon": False, "pdf.fonttype": 42,
})


def summary(cfg):
    rows = defaultdict(dict)
    for r in csv.DictReader(open(f"{ROOT}/{cfg}/merged/summary.csv")):
        rows[NAME[r["variant"]]][int(r["threads"])] = r
    return rows


fig, axes = plt.subplots(2, 2, figsize=(6.5, 4.4))
for ax, (cfg, title) in zip(axes.flat, CFGS):
    s = summary(cfg)
    for shim in ORDER:
        ts = sorted(s[shim])
        ax.plot([float(s[shim][t]["tps"]) for t in ts],
                [float(s[shim][t]["txn_p50_us"]) / 1000 for t in ts], **STYLE[shim])
    ax.set_yscale("log")
    # plain millisecond labels at 1-2-5 steps instead of 10^n with labelled minor ticks
    ax.yaxis.set_major_locator(LogLocator(subs=(1, 2, 5)))
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:,.0f}"))
    ax.yaxis.set_minor_formatter(NullFormatter())
    ax.set_xlim(left=0)
    ax.set_title(title, fontsize=8.5)
for ax in axes[1]:
    ax.set_xlabel("throughput (txn/s)")
for ax in axes[:, 0]:
    ax.set_ylabel("median latency (ms, log)")
handles = [plt.Line2D([], [], **STYLE[s]) for s in ORDER]
fig.legend(handles=handles, loc="upper center", ncol=3, bbox_to_anchor=(0.5, 1.01))
fig.tight_layout(rect=(0, 0, 1, 0.95))
fig.savefig(f"{OUT}/branches-latency.pdf", bbox_inches="tight")
print("written:", f"{OUT}/branches-latency.pdf")
