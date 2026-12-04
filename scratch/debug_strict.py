import sys
sys.path.insert(0, "/workspace")
import tempfile, shutil, time
from minidb.cluster import Cluster, Network
from minidb.client import Client, IN_DOUBT
from minidb.node import NodeDown

d = tempfile.mkdtemp()
try:
    c = Cluster(d, ["n0", "n1", "n2", "n3", "n4", "n5", "n6"],
                "quorum_fsync", Network(latency=0.001))
    c.elect("n0")
    cl = Client(c, "c", timeout=1.0, strict_in_doubt=True)
    c.nodes["n0"].add_hook("txn-002", "pre_append", "crash")
    verdicts = {}
    for i in range(4):
        t = f"txn-{i:03d}"
        m = [("a", f"k{i}", i), ("b", f"r{i}", i)]
        try:
            verdicts[t] = cl.write(m, txn=t).status
        except NodeDown:
            verdicts[t] = cl.receipts[t].status
        print(t, "->", verdicts[t])
        if c.nodes["n0"].role == "down":
            break
        time.sleep(0.05)
    c.failover("n0")
    print("--- after failover, reconcile txn-002 ---")
    r = cl.write([("a", "k2", 2), ("b", "r2", 2)], txn="txn-002")
    print("reconciled:", r.status, r.detail)
    for n in c.nodes.values():
        n.close()
finally:
    shutil.rmtree(d)
