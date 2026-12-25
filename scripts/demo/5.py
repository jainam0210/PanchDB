from common import compare, demo, fill, wait_for

with demo(5, "Every node stops and starts again",
          "The data is on disk and not only in memory. After all nodes were stopped and started "
          "again, every confirmed write is still there.",
          "Every confirmed write survived a stop of the whole cluster.") as d:
    c = d.c
    records = fill(d, 8)
    compare(d, records)
    arguments = f"MODE={c.mode} NODES={len(c.ids)}"
    with d.step("Stop all nodes", command=f"make down {arguments}", expected="no node answers") as s:
        c.down()
        wait_for("all stopped", lambda: not c.status())
        s.observed(f"none of the {len(c.ids)} nodes answers")
    with d.step("Start all nodes from their files", command=f"make up {arguments}",
                expected="the nodes read their files and elect a leader") as s:
        s.observed(f"all {len(c.ids)} nodes run, and node {c.up()} leads")
    compare(d, records)
