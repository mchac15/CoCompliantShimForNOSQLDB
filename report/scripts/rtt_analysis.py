import csv, glob, os, re, sys
from collections import Counter, defaultdict

ROOT = sys.argv[1]
CFGS = [("rtt2", 2), ("base", 10), ("rtt30", 30)]
NAME = {"nonspeculative-mysql@wound-wait": "nonspec",
        "speculative-mysql@wound-wait": "spec",
        "spec-fauto-anchor0-mysql@wound-wait": "adaptive"}
MEASURE = {"base": 30, "adaptive": 120}


def summary(cfg):
    rows = defaultdict(dict)
    for r in csv.DictReader(open(f"{ROOT}/{cfg}/merged/summary.csv")):
        rows[NAME[r["variant"]]][int(r["threads"])] = r
    return rows


def cascades(cfg):
    # (shim, threads) -> (cascade aborts, committed txns, measure seconds)
    out = {}
    for sub in ("base", "adaptive"):
        for f in glob.glob(f"{ROOT}/{cfg}/{sub}/txns-t*-skew0.95.csv"):
            t = int(re.search(r"txns-t(\d+)-", f).group(1))
            c, n = Counter(), Counter()
            for r in csv.DictReader(open(f)):
                v = NAME[r["variant"]] if sub == "base" else "adaptive"
                c[v] += r["causes"].split(";").count("shim_cascade")
                n[v] += r["outcome"] == "COMMITTED"
            for v in n:
                out[(v, t)] = (c[v], n[v], MEASURE[sub])
    return out


def node_stats(cfg):
    # (shim, threads) -> Counter of abort causes, summed over both nodes (whole run)
    out = {}
    for sub in ("base", "adaptive"):
        for d in glob.glob(f"{ROOT}/{cfg}/{sub}/t*-skew0.95-nodes"):
            t = int(re.search(r"/t(\d+)-", d).group(1))
            for f in glob.glob(f"{d}/*.log"):
                v = "adaptive" if sub == "adaptive" else ("nonspec" if "nonspeculative" in f else "spec")
                for line in open(f):
                    if line.startswith("stats s"):
                        out.setdefault((v, t), Counter()).update(
                            {k: int(x) for k, x in re.findall(r"(\w+)=(\d+)", line)})
    return out


def fanout(cfg):
    # threads -> mean F over the measured window (200 s .. 320 s), per node, and the events there
    out = {}
    for d in glob.glob(f"{ROOT}/{cfg}/adaptive/t*-skew0.95-nodes"):
        t = int(re.search(r"/t(\d+)-", d).group(1))
        per = []
        for f in sorted(glob.glob(f"{d}/*.log")):
            fs = [float(m.group(2)) for line in open(f)
                  if (m := re.search(r"t_ms=(\d+) .* F=([\d.]+)", line)) and 200000 <= int(m.group(1)) <= 320000]
            per.append(sum(fs) / len(fs) if fs else float("nan"))
        out[t] = per
    return out


for cfg, rtt in CFGS:
    s = summary(cfg)
    print(f"\n===== RTT {rtt} ms ({cfg})")
    print("peaks (max over the measured thread counts):")
    peaks = {}
    for v in ("nonspec", "spec", "adaptive"):
        ts = sorted(s[v])
        best = max(ts, key=lambda t: float(s[v][t]["tps"]))
        edge = " EDGE" if best in (ts[0], ts[-1]) else ""
        peaks[v] = (best, float(s[v][best]["tps"]), float(s[v][best]["txn_p50_us"]) / 1000,
                    float(s[v][best]["txn_p99_us"]) / 1000)
        print(f"  {v:9s} {peaks[v][1]:7.1f} tps at {best:>5} threads, p50 {peaks[v][2]:7.1f} ms, p99 {peaks[v][3]:8.1f} ms{edge}  (grid {ts[0]}..{ts[-1]})")
    for v in ("spec", "adaptive"):
        print(f"  peak gain {v} vs nonspec: {100 * (peaks[v][1] / peaks['nonspec'][1] - 1):+.1f}%  "
              f"p50 at peaks: {peaks['nonspec'][2] / peaks[v][2]:.2f}x lower  p99: {peaks['nonspec'][3] / peaks[v][3]:.2f}x lower")
    print("equal threads (tps; gain vs nonspec):")
    for t in sorted(s["nonspec"]):
        n = float(s["nonspec"][t]["tps"])
        line = f"  t={t:>5} nonspec {n:7.1f}"
        for v in ("spec", "adaptive"):
            if t in s[v]:
                x = float(s[v][t]["tps"])
                line += f" | {v} {x:7.1f} ({100 * (x / n - 1):+6.1f}%)"
        print(line)
    c = cascades(cfg)
    ns = node_stats(cfg)
    fo = fanout(cfg)
    print("cascades per committed txn (measured window) / per s; abort causes (whole run, both nodes); adaptive mean F per node:")
    for t in sorted(s["nonspec"]):
        line = f"  t={t:>5}"
        for v in ("spec", "adaptive"):
            if (v, t) in c:
                cc, n, m = c[(v, t)]
                line += f" | {v} {cc / max(n, 1):5.2f}/commit {cc / m:6.1f}/s"
        for v in ("nonspec", "spec", "adaptive"):
            st = ns.get((v, t))
            if st:
                tot = st["aborts"] or 1
                line += f" | {v[:4]} ab/commit {st['aborts'] / max(st['commits'], 1):4.2f} wnd {st['wounded'] / tot:.0%} cas {st['cascade'] / tot:.0%} pwd {st['prepare_wait_die'] / tot:.0%} coord {st['coordinator'] / tot:.0%}"
        if t in fo:
            line += " | F " + "/".join(f"{x:.2f}" for x in fo[t])
        print(line)
