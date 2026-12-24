from common import converge, populate, start, wait_for

c = start()
records = populate(c, 8)
converge(c, records)
c.down()
wait_for("all stopped", lambda: not c.status())
c.up()
converge(c, records)
