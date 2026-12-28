"""One node of the lab. All state is in memory and protected by one lock.

Nodes talk to each other with POST /internal. For every peer there is one queue and one background thread that
sends the queue in order and repeats a message until the peer confirms it. The receiver ignores repeated numbers.
So every message arrives exactly once and in the order it was sent (a FIFO channel).
"""
import json
import os
import threading
import time
import urllib.request
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = {p.split(":")[0]: p for p in os.environ["PEERS"].split(",")}     # e.g. {"node-b": "node-b:8000"}
SEND_TIMEOUT = 1                                # a connection to a cut node hangs: give up after 1 second
RETRY_PAUSE = 0.2

lock = threading.RLock()                        # protects everything below


# ---------- Channels between the nodes ----------

class Channel:
    """Sends messages to one peer, in order, until each one is confirmed."""

    def __init__(self, address):
        self.url = f"http://{address}/internal"
        self.queue = []
        self.next_seq = 1
        self.not_empty = threading.Condition(lock)
        threading.Thread(target=self.run, daemon=True).start()

    def send(self, kind, data):
        """Call with the lock held: then the order in the queue is the order of the events."""
        message = {"from": NODE_ID, "seq": self.next_seq, "kind": kind, "data": data}
        self.next_seq += 1
        self.queue.append(json.dumps(message).encode())
        self.not_empty.notify()

    def run(self):
        while True:
            with lock:
                while not self.queue:
                    self.not_empty.wait()
                body = self.queue[0]
            if self.post(body):                 # without the lock: the network may be slow
                with lock:
                    self.queue.pop(0)
            else:
                time.sleep(RETRY_PAUSE)

    def post(self, body):
        request = urllib.request.Request(self.url, body, {"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=SEND_TIMEOUT) as answer:
                answer.read()
                return True
        except (OSError, HTTPException):
            return False


channels = {peer: Channel(address) for peer, address in PEERS.items()}
last_seq = {peer: 0 for peer in PEERS}          # number of the last message received from each peer


def broadcast(kind, data):
    for channel in channels.values():
        channel.send(kind, data)


def receive(message):
    """Handle one message from a peer. Returns False if an earlier one is missing (then the peer repeats it)."""
    sender, seq = message["from"], message["seq"]
    with lock:
        if seq > last_seq[sender] + 1:
            return False
        if seq == last_seq[sender] + 1:         # a smaller number is a duplicate: confirm it and do nothing
            HANDLERS[message["kind"]](sender, message["data"])
            last_seq[sender] = seq
    return True


# ---------- Chat ----------

lamport = 0
vector = {}                                     # vector clock of this node, a missing counter means 0
log = []                                        # messages in the order this node shows them
shown = {}                                      # how many messages from each node are in the log
waiting = []                                    # (message, seen) that arrived before something they depend on


def merge_clocks(x, y):
    return {n: max(x.get(n, 0), y.get(n, 0)) for n in x.keys() | y.keys()}


def tick():
    """Count one event (sending or receiving) of this node in the vector clock."""
    vector[NODE_ID] = vector.get(NODE_ID, 0) + 1


def say(text):
    global lamport
    with lock:
        lamport += 1
        tick()
        message = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vector)}
        seen = dict(shown)                      # what the author could see, without the message itself
        show(message)
        broadcast("chat", {"message": message, "seen": seen})
        return message


def show(message):
    log.append(message)
    shown[message["from"]] = shown.get(message["from"], 0) + 1


def receive_chat(sender, data):
    """Keep the message aside, then show everything whose causes are already in the log."""
    waiting.append((data["message"], data["seen"]))
    while True:
        ready = [w for w in waiting if all(shown.get(n, 0) >= count for n, count in w[1].items())]
        if not ready:
            return
        waiting.remove(ready[0])                # only one: check again after every message that is shown
        deliver(ready[0][0])


def deliver(message):
    """The message counts as received now, not when it came from the network."""
    global lamport
    lamport = max(lamport, message["lamport"]) + 1
    vector.update(merge_clocks(vector, message["vc"]))
    tick()
    show(message)


# ---------- Replicated store ----------

store = {}                                      # key -> list of versions {"value", "vc"} that do not replace each other
used = {}                                       # key -> largest own counter ever used for this key


def covers(x, y):
    """True if clock x is equal to y or after it."""
    return all(x.get(n, 0) >= count for n, count in y.items())


def put(key, value, context):
    with lock:
        used[key] = max(used.get(key, 0), context.get(NODE_ID, 0)) + 1
        version = {"value": value, "vc": {**context, NODE_ID: used[key]}}
        add_version(key, version)
        broadcast("kv", {"key": key, "version": version})
        return version


def add_version(key, new):
    versions = store.get(key, [])
    if any(covers(old["vc"], new["vc"]) for old in versions):
        return                                  # we already have this version or a later one
    store[key] = [old for old in versions if not covers(new["vc"], old["vc"])] + [new]


def receive_kv(sender, data):
    add_version(data["key"], data["version"])


HANDLERS = {"chat": receive_chat, "kv": receive_kv}


# ---------- HTTP ----------

class Handler(BaseHTTPRequestHandler):
    timeout = 5                                 # do not keep threads for connections that died

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            with lock:
                messages = list(log)
            return self.reply(200, {"messages": messages})
        if self.path.startswith("/kv/"):
            with lock:
                versions = list(store.get(self.path[len("/kv/"):], []))
            return self.reply(200, {"versions": versions})
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        if self.path == "/internal":
            return self.reply(200 if receive(self.body()) else 409, {})
        if self.path == "/say":
            return self.reply(200, say(self.body()["text"]))
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            body = self.body()
            return self.reply(200, put(self.path[len("/kv/"):], body["value"], body.get("context") or {}))
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 128


if __name__ == "__main__":
    Server(("0.0.0.0", 8000), Handler).serve_forever()
