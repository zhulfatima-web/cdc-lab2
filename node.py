"""One node of the cluster: chat (Parts 1-3), key-value store (Part 4), bank with snapshots (Part 6).

All state is protected by one lock. Nodes talk to each other with POST /peer. Every peer has its own
Link: a queue and one background thread, so messages to one peer arrive exactly once and in order.
"""
import json
import os
import queue
import threading
import time
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

NODE_ID = os.environ["NODE_ID"]                                             # e.g. "node-a"
PEERS = {p.split(":")[0]: p for p in os.environ["PEERS"].split(",")}        # {"node-b": "node-b:8000", ...}

lock = threading.RLock()


# ---------- Links between nodes ----------

class Link:
    """Reliable FIFO channel to one peer. Sends one message at a time and repeats it until it is confirmed."""

    def __init__(self, address):
        self.url = f"http://{address}/peer"
        self.queue = queue.Queue()
        threading.Thread(target=self.run, daemon=True).start()

    def send(self, message):
        self.queue.put(message)                 # never blocks: the thread does the network work

    def run(self):
        seq = 0
        while True:
            message = self.queue.get()
            seq += 1
            data = json.dumps({"from": NODE_ID, "seq": seq, "message": message}).encode()
            while not self.post(data):
                time.sleep(0.2)

    def post(self, data):
        try:
            request = urllib.request.Request(self.url, data, {"Content-Type": "application/json"})
            with urllib.request.urlopen(request, timeout=1) as r:           # a cut network hangs, so 1 s limit
                r.read()
                return True
        except Exception:
            return False


links = {name: Link(address) for name, address in PEERS.items()}
last_seq = {name: 0 for name in PEERS}          # number of the last message handled from each peer


def broadcast(message):
    for link in links.values():
        link.send(message)


def receive(sender, seq, message):
    with lock:
        if seq <= last_seq[sender]:             # a repeat: we handled it, but our confirmation got lost
            return
        last_seq[sender] = seq
        handlers[message["type"]](sender, message)


# ---------- Vector clock helpers ----------

def covers(x, y):
    """True if every counter in y is <= the one in x, so x is equal to y or after y."""
    return all(x.get(node, 0) >= count for node, count in y.items())


# ---------- Parts 1-3: chat ----------

log = []                                        # messages shown, in order
waiting = []                                    # messages that arrived before something they depend on
lamport = 0
vector = {NODE_ID: 0}


def counts():
    """How many messages from each node are in our log."""
    result = {}
    for m in log:
        result[m["from"]] = result.get(m["from"], 0) + 1
    return result


def say(text):
    global lamport
    with lock:
        lamport += 1
        vector[NODE_ID] += 1
        seen = counts()                         # before adding the new message
        message = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vector)}
        log.append(message)
        broadcast({"type": "chat", "chat": message, "seen": seen})
        return message


def on_chat(sender, message):
    waiting.append(message)
    progress = True
    while progress:                             # showing one message can unblock others
        progress = False
        for m in list(waiting):
            if covers(counts(), m["seen"]):
                waiting.remove(m)
                show(m["chat"])
                progress = True


def show(chat):
    """The receive event: only here do the clocks move."""
    global lamport
    lamport = max(lamport, chat["lamport"]) + 1
    for node, count in chat["vc"].items():
        vector[node] = max(vector.get(node, 0), count)
    vector[NODE_ID] += 1
    log.append(chat)


# ---------- Part 4: replicated store ----------

store = {}                                      # key -> list of versions {"value", "vc"}
issued = {}                                     # key -> highest counter this node has used for the key


def put(key, value, context):
    with lock:
        issued[key] = max(issued.get(key, 0), context.get(NODE_ID, 0)) + 1
        version = {"value": value, "vc": {**context, NODE_ID: issued[key]}}
        add_version(key, version)
        broadcast({"type": "kv", "key": key, "version": version})
        return version


def add_version(key, new):
    versions = store.setdefault(key, [])
    if any(covers(old["vc"], new["vc"]) for old in versions):
        return                                  # we already have this version or a later one
    store[key] = [old for old in versions if not covers(new["vc"], old["vc"])] + [new]


def on_kv(sender, message):
    add_version(message["key"], message["version"])


# ---------- Part 6: bank and Chandy-Lamport snapshot ----------

balance = 1000
snapshots = {}                                  # id -> {"balance", "in_flight", "open"}


def transfer(to, amount):
    """Returns an error text, or None if the money was sent."""
    global balance
    if to not in PEERS or type(amount) is not int or amount <= 0:
        return "need another node in 'to' and a positive whole 'amount'"
    with lock:
        if amount > balance:
            return "not enough money"
        balance -= amount
        links[to].send({"type": "transfer", "amount": amount})


def on_transfer(sender, message):
    global balance
    balance += message["amount"]
    for s in snapshots.values():
        if sender in s["open"]:                 # sent before the sender's marker: it was in flight
            s["in_flight"][sender].append(message["amount"])


def record(sid):
    """Record our own balance, then send a marker on every link before anything else is sent."""
    snapshots[sid] = {"balance": balance, "in_flight": {p: [] for p in PEERS}, "open": set(PEERS)}
    broadcast({"type": "marker", "id": sid})


def start_snapshot():
    with lock:
        sid = uuid.uuid4().hex
        record(sid)
        return sid


def on_marker(sender, message):
    sid = message["id"]
    if sid not in snapshots:
        record(sid)
    snapshots[sid]["open"].discard(sender)      # everything after the marker is not part of the snapshot


handlers = {"chat": on_chat, "kv": on_kv, "transfer": on_transfer, "marker": on_marker}


# ---------- HTTP API ----------

class Handler(BaseHTTPRequestHandler):
    timeout = 10                                # do not keep a thread forever for a dead connection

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
                answer = {"messages": list(log)}
            return self.reply(200, answer)
        if self.path.startswith("/kv/"):
            with lock:
                answer = {"versions": list(store.get(unquote(self.path[4:]), []))}
            return self.reply(200, answer)
        if self.path == "/balance":
            return self.reply(200, {"balance": balance})
        if self.path.startswith("/snapshot/"):
            with lock:
                s = snapshots.get(self.path[len("/snapshot/"):])
                answer = s and {"done": not s["open"], "balance": s["balance"],
                                "in_flight": {p: list(x) for p, x in s["in_flight"].items()}}
            return self.reply(200, answer) if answer else self.reply(404, {"error": "unknown snapshot"})
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        body = self.body()
        if self.path == "/peer":
            receive(body["from"], body["seq"], body["message"])
            return self.reply(200, {"ok": True})
        if self.path == "/say":
            return self.reply(200, say(body["text"]))
        if self.path == "/transfer":
            error = transfer(body.get("to"), body.get("amount"))
            return self.reply(400, {"error": error}) if error else self.reply(200, {"ok": True})
        if self.path == "/snapshot":
            return self.reply(200, {"id": start_snapshot()})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        body = self.body()
        if self.path.startswith("/kv/"):
            return self.reply(200, put(unquote(self.path[4:]), body["value"], body.get("context") or {}))
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 128


if __name__ == "__main__":
    Server(("0.0.0.0", 8000), Handler).serve_forever()
