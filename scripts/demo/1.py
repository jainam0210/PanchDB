from common import compare, demo, fill, panchctl, probe

with demo(1, "Store, read and delete a value",
          "A value stored once can be read back, and every node gets a copy of it. "
          "A delete reaches every node as well.",
          "The value was stored, read and deleted, and all nodes agreed every time.") as d:
    c = d.c
    records = fill(d, 1)
    key, value = next(iter(records.items()))
    with d.step("Read it back", command=panchctl("get", key), expected=f'"{value}"') as s:
        got = c.ctl("get", key).stdout.strip()
        probe(c.leader(), "get", key, value)
        s.observed(f'"{got}"')
    compare(d, records)
    with d.step("Delete the value and read it again",
                command=f'{panchctl("delete", key)}   then   {panchctl("get", key)}',
                expected="the delete is confirmed, and the read finds nothing") as s:
        c.ctl("delete", key)
        answer = c.ctl("get", key, codes=(3,))
        s.observed(f'the delete was confirmed, and the read said "{answer.stderr.strip()}"')
    compare(d, {key: None})
