"""Figures for the RTT section of the report (vector PDFs).

usage: rtt_plots.py <sweep-final dir> <output dir>
"""
import csv, glob, os, re, sys
from collections import Counter, defaultdict

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FixedLocator, NullLocator, FuncFormatter

ROOT, OUT = sys.argv[1], sys.argv[2]
os.makedirs(OUT, exist_ok=True)

CFGS = [("rtt2", "RTT 2 ms"), ("base", "RTT 10 ms"), ("rtt30", "RTT 30 ms")]
NAME = {"nonspeculative-mysql@wound-wait": "nonspec",
        "speculative-mysql@wound-wait": "spec",
        "spec-fauto-anchor0-mysql@wound-wait": "adaptive"}
# fixed categorical order (validated: blue, orange, aqua), color follows the shim
STYLE = {
    "nonspec":  dict(color="#2a78d6", marker="o", linestyle="-",  label="non-speculative"),
    "spec":     dict(color="#eb6834", marker="s", linestyle="--", label="speculative"),
    "adaptive": dict(color="#1baf7a", marker="^", linestyle="-.", label="adaptive"),
}
ORDER = ("nonspec", "spec", "adaptive")
MEASURE = {"base": 30, "adaptive": 120}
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


def thread_axis(ax, ts):
    # a sparse, doubling set of ticks within the measured range, so the labels never collide
    ticks = [t for t in (50, 100, 200, 400, 800, 1600, 3200) if ts[0] <= t <= ts[-1]]
    if ts[-1] not in ticks and ts[-1] / ticks[-1] >= 1.9:
        ticks.append(ts[-1])
    ax.set_xscale("log")
    ax.xaxis.set_major_locator(FixedLocator(ticks))
    ax.xaxis.set_minor_locator(NullLocator())
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{int(v)}"))
    ax.tick_params(axis="x", labelsize=6.5)


def legend_top(fig):
    handles = [plt.Line2D([], [], **{k: v for k, v in STYLE[s].items()}) for s in ORDER]
    fig.legend(handles=handles, loc="upper center", ncol=3, bbox_to_anchor=(0.5, 1.02))


# Figure 1: throughput vs threads
fig, axes = plt.subplots(1, 3, figsize=(6.5, 2.4))
for ax, (cfg, title) in zip(axes, CFGS):
    s = summary(cfg)
    for shim in ORDER:
        ts = sorted(s[shim])
        ax.plot(ts, [float(s[shim][t]["tps"]) for t in ts], **STYLE[shim])
    thread_axis(ax, sorted(s["nonspec"]))
    ax.set_ylim(bottom=0)
    ax.set_title(title, fontsize=8.5)
    ax.set_xlabel("client threads")
axes[0].set_ylabel("throughput (txn/s)")
legend_top(fig)
fig.tight_layout(rect=(0, 0, 1, 0.92))
fig.savefig(f"{OUT}/rtt-throughput.pdf", bbox_inches="tight")

# Figure 2: median transaction latency vs throughput
fig, axes = plt.subplots(1, 3, figsize=(6.5, 2.4))
for ax, (cfg, title) in zip(axes, CFGS):
    s = summary(cfg)
    for shim in ORDER:
        ts = sorted(s[shim])
        ax.plot([float(s[shim][t]["tps"]) for t in ts],
                [float(s[shim][t]["txn_p50_us"]) / 1000 for t in ts], **STYLE[shim])
    ax.set_yscale("log")
    ax.set_xlim(left=0)
    ax.set_title(title, fontsize=8.5)
    ax.set_xlabel("throughput (txn/s)")
axes[0].set_ylabel("median latency (ms, log)")
legend_top(fig)
fig.tight_layout(rect=(0, 0, 1, 0.92))
fig.savefig(f"{OUT}/rtt-latency.pdf", bbox_inches="tight")


# Figure 3: cascade aborts per committed transaction (measured window)
def cascades(cfg):
    out = defaultdict(dict)
    for sub in ("base", "adaptive"):
        for f in glob.glob(f"{ROOT}/{cfg}/{sub}/txns-t*-skew0.95.csv"):
            t = int(re.search(r"txns-t(\d+)-", f).group(1))
            c, n = Counter(), Counter()
            for r in csv.DictReader(open(f)):
                v = NAME[r["variant"]] if sub == "base" else "adaptive"
                c[v] += r["causes"].split(";").count("shim_cascade")
                n[v] += r["outcome"] == "COMMITTED"
            for v in n:
                out[v][t] = c[v] / max(n[v], 1)
    return out


fig, axes = plt.subplots(1, 3, figsize=(6.5, 2.4), sharey=True)
top = 0
for ax, (cfg, title) in zip(axes, CFGS):
    c = cascades(cfg)
    for shim in ("spec", "adaptive"):
        ts = sorted(c[shim])
        ax.plot(ts, [c[shim][t] for t in ts], **STYLE[shim])
        top = max(top, max(c[shim].values()))
    thread_axis(ax, sorted(c["spec"]))
    ax.set_title(title, fontsize=8.5)
    ax.set_xlabel("client threads")
axes[0].set_ylim(0, top * 1.05)
axes[0].set_ylabel("cascade aborts per commit")
handles = [plt.Line2D([], [], **STYLE[s]) for s in ("spec", "adaptive")]
fig.legend(handles=handles, loc="upper center", ncol=2, bbox_to_anchor=(0.5, 1.02))
fig.tight_layout(rect=(0, 0, 1, 0.92))
fig.savefig(f"{OUT}/rtt-cascades.pdf", bbox_inches="tight")


# Figure 4: the adaptive shim over time, a case where it works and one where it does not
def series(path, variant=None):
    pts = []
    for r in csv.DictReader(open(path)):
        if variant and r["variant"] != variant:
            continue
        pts.append((float(r["t_s"]), float(r["tps"])))
    return pts


def smooth(pts, w=15):
    xs = [p[0] for p in pts]
    ys = [p[1] for p in pts]
    out = []
    for i in range(len(ys)):
        lo = max(0, i - w + 1)
        out.append(sum(ys[lo:i + 1]) / (i + 1 - lo))
    return xs, out


def fanout(cfg, t):
    nodes = []
    for f in sorted(glob.glob(f"{ROOT}/{cfg}/adaptive/t{t}-skew0.95-nodes/*.log")):
        pts = [(0.0, 2.0)]
        for line in open(f):
            m = re.search(r"t_ms=(\d+) .* F=([\d.]+)", line)
            if m:
                pts.append((int(m.group(1)) / 1000, float(m.group(2))))
        nodes.append(pts)
    return nodes


CASES = [("base", 1200, "RTT 10 ms, 1200 threads"), ("rtt2", 1200, "RTT 2 ms, 1200 threads")]
fig, axes = plt.subplots(2, 2, figsize=(6.5, 3.6), sharex=True, gridspec_kw={"height_ratios": [3, 2]})
for col, (cfg, t, title) in enumerate(CASES):
    s = summary(cfg)
    ax = axes[0][col]
    xs, ys = smooth(series(f"{ROOT}/{cfg}/adaptive/timeseries-t{t}-skew0.95.csv"))
    ax.plot(xs, ys, color=STYLE["adaptive"]["color"], linestyle="-", linewidth=1.2, label="adaptive")
    for shim in ("nonspec", "spec"):
        level = float(s[shim][t]["tps"])
        ax.axhline(level, color=STYLE[shim]["color"], linestyle=STYLE[shim]["linestyle"], linewidth=1.5)
        ax.annotate(f"{STYLE[shim]['label']} (measured)", (4, level), xytext=(0, 3),
                    textcoords="offset points", ha="left", va="bottom", fontsize=6.5, color=INK)
    ax.axvspan(200, 320, color="#f0efec", zorder=0)
    ax.set_ylim(bottom=0)
    ax.set_title(title, fontsize=8.5)
    if col == 0:
        ax.set_ylabel("throughput (txn/s)")
    ax = axes[1][col]
    for i, pts in enumerate(fanout(cfg, t)):
        ax.step([p[0] for p in pts], [p[1] for p in pts], where="post", color=STYLE["adaptive"]["color"],
                linestyle="-" if i == 0 else ":", linewidth=1.2, label=f"node {i}")
    ax.axvspan(200, 320, color="#f0efec", zorder=0)
    ax.set_ylim(0, 8.5)
    ax.set_xlim(0, 320)
    ax.set_xlabel("seconds since the start of the run")
    if col == 0:
        ax.set_ylabel("fanout cap $F$")
        ax.legend(loc="upper right", fontsize=7)
fig.tight_layout()
fig.savefig(f"{OUT}/adaptive-over-time.pdf", bbox_inches="tight")
print("written:", sorted(os.listdir(OUT)))
