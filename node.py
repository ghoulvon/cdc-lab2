"""One node: chat with logical clocks, a replicated key-value store, and a bank with snapshots.

How it works:
- All state lives in memory and is protected by one lock, so every event on a node is atomic.
- Nodes talk over one FIFO channel per peer: items are numbered 1, 2, 3..., one thread per peer
  sends them until they are acknowledged, and the receiver accepts each number once and in order.
  Chat messages, store versions, money and snapshot markers all use this channel.
"""
import http.client
import json
import os
import signal
import sys
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

NODE_ID = os.environ["NODE_ID"]                                             # e.g. "node-a"
PEERS = {p.split(":")[0]: p for p in os.environ["PEERS"].split(",") if p}   # {"node-b": "node-b:8000", ...}
NODES = [NODE_ID, *PEERS]

TIMEOUT = 1             # seconds; a cut connection hangs, so give up and try again
RETRY_PAUSE = 0.2       # seconds between two attempts
BATCH = 100             # send at most this many items in one request

# The one lock for all the state below. Sender threads also wait on it for new items.
lock = threading.Condition()


# ---------- FIFO channels: every item arrives exactly once and in the order it was sent ----------

outbox = {p: [] for p in PEERS}         # items this peer has not acknowledged yet
sent = {p: 0 for p in PEERS}            # number of the last item queued for this peer
received = {p: 0 for p in PEERS}        # number of the last item accepted from this peer


def queue(peer, kind, data):
    """Put one item into the channel to a peer. The caller holds the lock."""
    sent[peer] += 1
    outbox[peer].append({"seq": sent[peer], "kind": kind, "data": data})
    lock.notify_all()


def broadcast(kind, data):
    for peer in PEERS:
        queue(peer, kind, data)


def post(address, body):
    connection = http.client.HTTPConnection(address, timeout=TIMEOUT)
    try:
        connection.request("POST", "/internal", json.dumps(body), {"Content-Type": "application/json"})
        response = connection.getresponse()
        if response.status != 200:
            raise OSError(f"HTTP {response.status}")
        return json.loads(response.read())
    finally:
        connection.close()


def sender(peer):
    """Background thread, one per peer. Never holds the lock while it uses the network."""
    while True:
        with lock:
            while not outbox[peer]:
                lock.wait()
            batch = outbox[peer][:BATCH]
        try:
            ack = post(PEERS[peer], {"from": NODE_ID, "items": batch})["received"]
        except (OSError, http.client.HTTPException, ValueError):
            time.sleep(RETRY_PAUSE)     # no answer: the items stay in the outbox and are sent again
            continue
        with lock:
            outbox[peer] = [item for item in outbox[peer] if item["seq"] > ack]


def receive(peer, items):
    """Accept new items from a peer. Returns the number of the last accepted item."""
    with lock:
        for item in items:
            if item["seq"] == received[peer] + 1:       # smaller: a duplicate, ignore it
                received[peer] += 1
                HANDLERS[item["kind"]](peer, item["data"])
        return received[peer]


# ---------- Parts 1-3: chat with a Lamport clock, a vector clock and causal order ----------

log = []                                # messages in the order this node showed them
waiting = []                            # messages that arrived before something they depend on
shown = {n: 0 for n in NODES}           # how many messages from each node are in the log
lamport = 0
vector = {n: 0 for n in NODES}


def show(sender_id, message):
    log.append({"text": message["text"], "from": sender_id, "lamport": message["lamport"], "vc": message["vc"]})
    shown[sender_id] += 1


def say(text):
    global lamport
    with lock:
        lamport += 1
        vector[NODE_ID] += 1
        # "seen" is counted before this message is added to the log.
        message = {"text": text, "lamport": lamport, "vc": dict(vector), "seen": dict(shown)}
        show(NODE_ID, message)
        broadcast("chat", message)


def on_chat(peer, message):
    waiting.append((peer, message))
    # Showing one message can make another one ready, so repeat until nothing is ready.
    while ready := next((w for w in waiting if can_show(w[1])), None):
        waiting.remove(ready)
        deliver(*ready)


def can_show(message):
    return all(shown[n] >= count for n, count in message["seen"].items())


def deliver(peer, message):
    """The receive event: it happens when the message is shown, not when it arrives."""
    global lamport
    lamport = max(lamport, message["lamport"]) + 1
    for n, count in message["vc"].items():
        vector[n] = max(vector[n], count)
    vector[NODE_ID] += 1
    show(peer, message)


# ---------- Part 4: replicated store with one vector clock per version ----------

store = {}                              # key -> list of versions {"value", "vc"}, all concurrent
last_write = {}                         # key -> highest own counter this node knows for the key


def covers(x, y):
    """Clock x is equal to y or after it."""
    return all(x.get(n, 0) >= count for n, count in y.items())


def put(key, value, context):
    with lock:
        # Not just context + 1: a client with an old context must not make us reuse a counter.
        counter = max(last_write.get(key, 0), context.get(NODE_ID, 0)) + 1
        last_write[key] = counter
        version = {"value": value, "vc": {**context, NODE_ID: counter}}
        add_version(key, version)
        broadcast("version", {"key": key, "version": version})


def add_version(key, new):
    versions = store.setdefault(key, [])
    if any(covers(v["vc"], new["vc"]) for v in versions):
        return                          # we already have this version or a later one
    store[key] = [v for v in versions if not covers(new["vc"], v["vc"])] + [new]


def on_version(peer, data):
    add_version(data["key"], data["version"])


# ---------- Part 6: bank account with the Chandy-Lamport snapshot ----------

balance = 1000
snapshots = {}                          # id -> {"balance", "in_flight", "open": channels still recorded}


def transfer(target, amount):
    global balance
    with lock:
        balance -= amount               # may go below zero: the lab defines no overdraft rule
        queue(target, "money", amount)


def on_money(peer, amount):
    global balance
    balance += amount
    for snapshot in snapshots.values():
        if peer in snapshot["open"]:    # sent before the peer's marker, received after our recording
            snapshot["in_flight"][peer].append(amount)


def record(sid):
    """Record the own balance and send markers, in one step: no transfer can get in between."""
    snapshots[sid] = {"balance": balance, "in_flight": {p: [] for p in PEERS}, "open": set(PEERS)}
    broadcast("marker", sid)


def start_snapshot():
    sid = uuid.uuid4().hex
    with lock:
        record(sid)
    return sid


def on_marker(peer, sid):
    if sid not in snapshots:
        record(sid)
    snapshots[sid]["open"].discard(peer)        # everything the peer sent before its recording is here


HANDLERS = {"chat": on_chat, "version": on_version, "money": on_money, "marker": on_marker}


# ---------- HTTP API ----------

class Handler(BaseHTTPRequestHandler):
    timeout = 5                         # do not keep a thread forever for a client that was cut off

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")
        if not isinstance(body, dict):
            raise ValueError("the body must be a JSON object")
        return body

    def handle_request_safely(self, route):
        try:
            status, answer = route()
        except (ValueError, KeyError, TypeError, AttributeError) as e:
            status, answer = 400, {"error": f"bad request: {e!r}"}
        self.reply(status, answer)

    def do_GET(self):
        self.handle_request_safely(self.get)

    def do_POST(self):
        self.handle_request_safely(self.post)

    def do_PUT(self):
        self.handle_request_safely(self.put)

    def get(self):
        if self.path == "/health":
            return 200, {"node": NODE_ID}
        with lock:
            if self.path == "/log":
                return 200, {"messages": list(log)}
            if self.path.startswith("/kv/"):
                return 200, {"versions": list(store.get(unquote(self.path[4:]), []))}
            if self.path == "/balance":
                return 200, {"balance": balance}
            if self.path.startswith("/snapshot/"):
                s = snapshots.get(self.path[len("/snapshot/"):])
                if s:
                    in_flight = {p: list(amounts) for p, amounts in s["in_flight"].items()}
                    return 200, {"done": not s["open"], "balance": s["balance"], "in_flight": in_flight}
        return 404, {"error": "not found"}

    def post(self):
        body = self.body()
        if self.path == "/internal":
            return 200, {"received": receive(body["from"], body["items"])}
        if self.path == "/say":
            say(body["text"])
            return 200, {"ok": True}
        if self.path == "/transfer":
            target, amount = body["to"], body["amount"]
            if target not in PEERS or type(amount) is not int or amount <= 0:
                raise ValueError("need another node and a positive whole amount")
            transfer(target, amount)
            return 200, {"ok": True}
        if self.path == "/snapshot":
            return 200, {"id": start_snapshot()}
        return 404, {"error": "not found"}

    def put(self):
        body = self.body()
        if not self.path.startswith("/kv/"):
            return 404, {"error": "not found"}
        context = body.get("context") or {}
        if not all(type(count) is int for count in context.values()):
            raise ValueError("context must map nodes to whole numbers")
        put(unquote(self.path[4:]), body["value"], context)
        return 200, {"ok": True}

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 128            # the default of 5 is small for bursts of connections


if __name__ == "__main__":
    # In a container this process is PID 1, and PID 1 ignores SIGTERM unless it has a handler.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    for name in PEERS:
        threading.Thread(target=sender, args=(name,), daemon=True).start()
    Server(("0.0.0.0", 8000), Handler).serve_forever()
