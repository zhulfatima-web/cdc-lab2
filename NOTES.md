# Notes

Team: Your Name, Partner Name

**How to run my image:**

```bash
IMAGE=ghcr.io/YOUR-NAME/cdc-lab2:FULL_COMMIT_SHA docker compose up
curl -X POST localhost:8001/say -d '{"text": "hi"}'    # node-a
curl localhost:8003/log                                # node-c
```

The image name is lowercase. The SHA is the commit whose `publish` job passed in Actions.

**One design decision and why:**

Every node has one queue and one background thread per peer. The thread sends one message at a time, with a
sequence number, and repeats it (1 s timeout) until the peer confirms it. The receiver ignores a number it has
already handled. This gives three things at once: `/say` and `PUT` answer immediately, because they only
add to a queue; a message whose confirmation was lost is not shown twice; and messages on one link never
overtake each other. The snapshot needs that last one: the marker must arrive after all money sent before it.
The price is that one slow message delays everything behind it on the same link, but not the other link.
Sequence numbers are kept in memory, so a restarted node cannot rejoin the cluster.

**One bug I had, how I found it, and a link to the commit that fixed it:**

TODO
