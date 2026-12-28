# Notes

Team: Zakharov Aleksei, IT-2402 (solo)

**How to run my image:**

Take the full SHA of the last commit on `main` and start three nodes with the `compose.yml` of this repository:

```bash
export IMAGE=ghcr.io/paranoid-iphone/cdc-lab2:$(git rev-parse origin/main)
docker compose up -d                          # node-a: 8001, node-b: 8002, node-c: 8003
curl -X POST localhost:8001/say -d '{"text": "hi"}'
curl localhost:8003/log
docker compose down
```

**One design decision and why:**

Every node has one FIFO queue and one background thread per peer, and all traffic (chat, store, money, snapshot markers)
goes through it. A message gets a sequence number and is repeated until the peer confirms it. The receiver ignores
numbers it has already handled. This gives three things at once:

- A client never waits for the network: a request only changes local state and adds to the queues.
- A message arrives exactly once, even if the confirmation was lost and the message was sent again.
- Messages between two nodes stay in order. The Chandy-Lamport snapshot needs this: money that comes before the marker
  belongs to the snapshot, money after it does not.

The price: one message that cannot be delivered holds up everything behind it for that peer. Also, a node that restarts
loses its memory and cannot rejoin, because its peers continue with the old sequence numbers. The lab keeps all data in
memory, so I accepted this.

**One bug I had, how I found it, and a link to the commit that fixed it:**

`PUT /kv/<key>` stored any `context` without checking it. With `{"node-b": "oops"}` the node answered 200 and sent the
broken clock to the others. The next write to that key crashed, because Python cannot compare a string with a number,
so the key could not be written any more. The lab tests did not show it. It was found by reading the code again and asking
what happens with a wrong request, and confirmed with a new test, `tests/test_bad_input.py`, that failed before the fix.
Now such a request gets status 400:
[b14aa50](https://github.com/paranoid-iphone/cdc-lab2/commit/b14aa504d263c4529642af6383166d0e4ceefc06)
