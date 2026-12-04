import sys
sys.path.insert(0, "/workspace")
import tempfile, shutil, time
from minidb.cluster import Cluster, Network
from minidb.client import Client, COMMITTED, IN_DOUBT
from minidb.oracle import Oracle

d = tempfile.mkdtemp()
try:
    c = Cluster(d, ["n0", "n1", "n2"], "quorum_fsync", Network(latency=0.0005))
    c.elect("n0")
    cl = Client(c, "c", timeout=2)
    o = Oracle()
    muts = {}
    for i in range(8):
        t = f"t{i}"
        m = [("a", f"k{i%3}", i), ("b", f"r{i}", i)]
        muts[t] = m
        o.record(t, m)

    # t3 在多数派确认之后、回执之前崩主
    c.nodes["n0"].add_hook("t3", "post_quorum", "crash")
    results = {}
    for i in range(5):
        t = f"t{i}"
        try:
            results[t] = cl.write(muts[t], txn=t).status
        except Exception as e:
            results[t] = f"EXC {type(e).__name__}"
            break
    time.sleep(0.1)
    c.failover("n0")
    # 对账 t3
    r3 = cl.write(muts["t3"], txn="t3")
    results["t3"] = r3.status
    print("t3 对账结果:", r3)
    for i in range(5, 8):
        t = f"t{i}"
        results[t] = cl.write(muts[t], txn=t).status
    c.restart_node("n0")
    time.sleep(0.1)
    for t, v in results.items():
        o.note_verdict(t, v)
    print(o.verify(c, cl).summary())
    for n in c.nodes.values():
        n.close()
finally:
    shutil.rmtree(d)
