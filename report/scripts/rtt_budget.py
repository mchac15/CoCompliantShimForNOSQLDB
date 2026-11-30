import glob, re, sys
from collections import Counter

ROOT = sys.argv[1]
KEYS = ("commits", "committed_lifetime_us_total", "committed_lock_wait_us_total",
        "committed_prepare_wait_us_total", "committed_post_vote_us_total")

for cfg, rtt in (("rtt2", 2), ("base", 10), ("rtt30", 30)):
    print(f"== RTT {rtt} ms: per committed txn (ms): lifetime | lock wait | prepare wait | post-vote")
    for t in (100, 200, 400, 800):
        for sub, var in (("base", "nonspeculative"), ("base", "speculative"), ("adaptive", "speculative")):
            tot = Counter()
            for f in glob.glob(f"{ROOT}/{cfg}/{sub}/t{t}-skew0.95-nodes/rep1-{var}-mysql@wound-wait-s*.log"):
                for line in open(f):
                    if line.startswith("speculation s") or line.startswith("stats s"):
                        for k, v in re.findall(r"(\w+)=(\d+)\b", line):
                            if k in KEYS:
                                tot[k] = tot[k] + int(v) if not (k == "commits" and line.startswith("stats")) else tot[k]
            n = tot["commits"]
            if not n:
                continue
            name = "adaptive" if sub == "adaptive" else var[:7]
            vals = [tot[k] / n / 1000 for k in KEYS[1:]]
            print(f"  t={t:>4} {name:8s} " + " | ".join(f"{v:7.1f}" for v in vals))
