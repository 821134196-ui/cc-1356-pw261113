import sys
sys.path.insert(0, "/workspace")
import tempfile, shutil, time
from minidb.cluster import Cluster, Network
from minidb.client import Client
from minidb.oracle import Oracle

d = tempfile.mkdtemp()
try:
    c = Cluster(d, ["n0", "n1", "n2"], "quorum_fsync", Network(latency=0.0005))
    c.elect("n0")
    cl = Client(c, "smoke", timeout=2)
    o = Oracle()
    for i in range(6):
        t = f"t{i}"
        m = [("accounts", f"k{i%3}", i * 10), ("ledger", f"r{i}", i)]
        o.record(t, m); o.note_verdict(t, "COMMITTED")
        r = cl.write(m, txn=t)
        print(r)
    time.sleep(0.1)
    print(o.verify(c, cl).summary())
    for nid, n in c.nodes.items():
        n.close()
finally:
    shutil.rmtree(d)
