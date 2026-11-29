#!/usr/bin/env bash
# Extends the final sweep (scripts/bench-sweep.sh) to higher thread counts for the configurations whose
# throughput had not peaked yet by 1200 threads (non-speculative still rising, or every system flat), so that
# each curve shows its peak and the degradation after it. The new points go into the existing result
# folders: the plots pick them up as they are.
#
#   scripts/bench-sweep-extend.sh              # runs (or resumes) the extension
#   DRY_RUN=1 scripts/bench-sweep-extend.sh    # prints the commands and the expected durations
#   SMOKE=1 scripts/bench-sweep-extend.sh      # the heaviest point once, 5 s + 10 s: connections, memory
#
#   1600 2400   base b2-onehot b4-onehot b6-onehot b4-allhot ratio25 ratio75   (skew 0.95, SWEEP_OUT)
#   2400 3200   rtt30: a 3x longer round trip moves the peak to about 3x the threads
#   1600 2400   ops50 ops100 at skew 0.8                                       (OPS_OUT)
# rtt2 and the skew-0.95 ops50 / ops100 already peaked (or saturate from 50 threads): not rerun.
#
# Env: SWEEP_OUT (bench-results/sweep-final), OPS_OUT (bench-results/sweep-ops-skew08), DRY_RUN, SMOKE,
#      DB_MAX_CONNECTIONS (20000: each shim node's MySQL pool grows to threads x branches x 2).
# The calls run one after the other: each restarts MySQL, so never run another sweep at the same time.
set -uo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
sweep_out="${SWEEP_OUT:-bench-results/sweep-final}"
ops_out="${OPS_OUT:-bench-results/sweep-ops-skew08}"
export DB_MAX_CONNECTIONS="${DB_MAX_CONNECTIONS:-20000}"

if [[ "${DRY_RUN:-0}" != 1 ]]; then
    nofile=$(ulimit -n)
    if [[ "$nofile" != unlimited && "$nofile" -lt 32768 ]]; then
        echo "ulimit -n is $nofile: raise it first (ulimit -n 65536, at most ulimit -Hn); every client thread" \
            "holds sockets to the shim nodes, and the nodes to MySQL" >&2
        exit 2
    fi
fi

if [[ "${SMOKE:-0}" == 1 ]]; then
    # 6 branches at 2400 threads: the most connections of the extension
    exec env THREADS_LIST=2400 ADAPTIVE_WARMUP_S=5 ADAPTIVE_MEASURE_S=10 BASE_WARMUP_S=5 BASE_MEASURE_S=10 \
        ONLY=b6-onehot SWEEP_OUT="${sweep_out}-smoke-extend" "$root/scripts/bench-sweep.sh"
fi

status=0
env THREADS_LIST="1600 2400" ONLY="base b2-onehot b4-onehot b6-onehot b4-allhot ratio25 ratio75" \
    SWEEP_OUT="$sweep_out" "$root/scripts/bench-sweep.sh" || status=1
env THREADS_LIST="2400 3200" ONLY="rtt30" SWEEP_OUT="$sweep_out" "$root/scripts/bench-sweep.sh" || status=1
env SKEWS=0.8 THREADS_LIST="1600 2400" ONLY="ops50 ops100" SWEEP_OUT="$ops_out" "$root/scripts/bench-sweep.sh" || status=1
exit "$status"
