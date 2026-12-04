import sys
sys.path.insert(0, "/workspace")
import minidb.harness as h

# 阻止 runner 关闭节点和删除目录，便于事后检查
orig = h.FuzzRunner.run
def run_keep(self):
    import shutil
    self._owned_dir = False
    res = orig(self)
    return res
h.FuzzRunner.run = run_keep

r = h.FuzzRunner("quorum_fsync", n_txns=24, seed=7,
                 basedir="/tmp/minidb-debug").run()
print(r.verify_problems[:3])

# 重新打开集群检查
import time
from minidb.cluster import Cluster, Network
from minidb.client import Client
c = Cluster("/tmp/minidb-debug", [f"n{i}" for i in range(7)], "quorum_fsync",
            Network(latency=0.0001))
for nid, n in c.nodes.items():
    snap = n.storage.snapshot()
    print(nid, "role=", n.role, "epoch=", n.epoch,
          "k1=", n.storage.get("accounts", "k1"),
          "k2=", n.storage.get("accounts", "k2"),
          "applied=", len(n.storage.applied_txns))
    n.close()
