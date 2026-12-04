import sys
sys.path.insert(0, "/workspace")
import tempfile, shutil, time
from minidb.cluster import Cluster, Network
from minidb.client import Client

d = tempfile.mkdtemp()
try:
    c = Cluster(d, ["n0", "n1", "n2", "n3", "n4"], "quorum_fsync", Network(latency=0.001))
    c.elect("n0")
    cl = Client(c, "c", timeout=1.0)
    c.nodes["n0"].add_hook("t2", "pre_append", "crash")
    for i in range(4):
        t = f"t{i}"
        m = [("a", f"k{i}", i), ("b", f"r{i}", i)]
        r = cl.write(m, txn=t)
        print(r)
        if c.nodes["n0"].role == "down":
            print(">>> n0 down after", t)
            break
        time.sleep(0.06)
    print("alive:", [nid for nid, n in c.nodes.items() if n.role != "down"])
    c.failover("n0")
    print("after failover, t2 receipt:", cl.receipts.get("t2"))
    r = cl.write([("a", "k2", 2), ("b", "r2", 2)], txn="t2")
    print("reconcile t2:", r)
    for n in c.nodes.values():
        n.close()
finally:
    shutil.rmtree(d)
