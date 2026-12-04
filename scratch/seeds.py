import sys
sys.path.insert(0, "/workspace")
from minidb.harness import FuzzRunner

for seed in (1, 2, 3, 7, 11, 42):
    for mode in ("quorum_fsync", "local_fsync_async", "nofsync"):
        r = FuzzRunner(mode, n_txns=18, seed=seed).run()
        flag = "OK " if r.verify_ok else "FAIL"
        print(f"seed={seed:<3} {mode:<18} {flag} "
              f"outcomes={r.crash_outcomes} indoubt={r.in_doubt_initial}")
        if not r.verify_ok:
            for p in r.verify_problems[:3]:
                print("   ", p)
