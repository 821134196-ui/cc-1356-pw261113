import sys
sys.path.insert(0, "/workspace")
from minidb.harness import FuzzRunner

for mode in ("quorum_fsync", "local_fsync_async", "nofsync"):
    print("=" * 72)
    print("mode:", mode)
    r = FuzzRunner(mode, n_txns=24, seed=7).run()
    print("verify_ok:", r.verify_ok)
    for p in r.verify_problems:
        print("  PROBLEM:", p)
    print("committed/not/indoubt:", r.committed, r.not_committed,
          r.in_doubt_initial, "resolved ->", r.in_doubt_resolved_committed,
          r.in_doubt_resolved_aborted)
    print("crash outcomes:", r.crash_outcomes)
    print("lost:", r.lost_after_failover)
    print("fsyncs:", r.fsyncs)
    print("stats(ms):", {k: round(v, 3) for k, v in r.stats().items()})
    for _, ev in r.events:
        print("  event:", ev)
