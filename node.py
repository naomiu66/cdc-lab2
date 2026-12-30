"""One node. Start from this file or replace it: any language is fine, only the HTTP API counts."""
import http.client
import json
import os
import queue
import threading
import time
import urllib.parse
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = {address.split(":")[0]: address for address in os.environ["PEERS"].split(",")}     # name -> address

lock = threading.Lock()                         # protects the variables below: requests run in parallel threads
clock = 0                                       # Lamport clock of this node
vc = {}                                         # vector clock: events per node, a missing node counts as 0
log = []                                        # messages in the order this node received them
shown = {}                                      # how many messages from each node are in the log
waiting = []                                    # messages that arrived before something their sender had seen
received = set()                                # (from, lamport) of messages from other nodes, to ignore duplicates
store = {}                                      # key -> list of versions {"value", "vc"}; more than one = conflict
used = {}                                       # key -> highest counter this node has given to a write of that key
balance = 1000                                  # bank account of this node
transfers = 0                                   # how many transfers this node has sent, used to number them
paid = set()                                    # (from, number) of received transfers, to ignore duplicates
snapshots = {}                                  # id -> {"balance", "in_flight", "recording"}, see record()
outbox = {peer: queue.Queue() for peer in PEERS}        # one queue per peer: a cut peer does not delay the other


def broadcast(path, body):
    for q in outbox.values():
        q.put((path, body))


def say(text):
    global clock
    with lock:
        clock += 1
        vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
        message = {"text": text, "from": NODE_ID, "lamport": clock, "vc": dict(vc),
                   "seen": dict(shown)}
        log.append(message)
        shown[NODE_ID] = shown.get(NODE_ID, 0) + 1
        broadcast("/message", message)


def receive(message):
    key = (message["from"], message["lamport"])
    with lock:
        if key in received:
            return
        received.add(key)
        waiting.append(message)
        while (ready := next((m for m in waiting if can_show(m)), None)) is not None:
            waiting.remove(ready)
            show(ready)


def can_show(message):
    return all(shown.get(node, 0) >= count for node, count in message["seen"].items())


def show(message):
    global clock
    clock = max(clock, message["lamport"]) + 1
    for node, count in message["vc"].items():
        vc[node] = max(vc.get(node, 0), count)
    vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
    log.append(message)
    shown[message["from"]] = shown.get(message["from"], 0) + 1


def covers(x, y):
    return all(x.get(node, 0) >= count for node, count in y.items())


def write(key, value, context):
    with lock:
        used[key] = max(used.get(key, 0), context.get(NODE_ID, 0)) + 1
        version = {"value": value, "vc": {**context, NODE_ID: used[key]}}
        merge(key, version)
        broadcast("/replicate", {"key": key, "version": version})


def merge(key, new):
    versions = store.get(key, [])
    if any(covers(v["vc"], new["vc"]) for v in versions):
        return
    store[key] = [v for v in versions if not covers(new["vc"], v["vc"])] + [new]


def transfer(to, amount):
    """The money leaves at once and is in flight until the other node receives it."""
    global balance, transfers
    with lock:
        balance -= amount
        transfers += 1
        outbox[to].put(("/money", {"from": NODE_ID, "number": transfers, "amount": amount}))


def receive_money(sender, number, amount):
    global balance
    with lock:
        if (sender, number) in paid:            # a retry must not create money
            return
        paid.add((sender, number))
        balance += amount
        for snapshot in snapshots.values():
            if sender in snapshot["recording"]:         # sent before the sender's marker, received after our record
                snapshot["in_flight"][sender].append(amount)


def record(sid):
    """Record our own state and send markers. Call with the lock held: no transfer may slip in between the two."""
    snapshots[sid] = {"balance": balance,
                      "in_flight": {peer: [] for peer in outbox},
                      "recording": set(outbox)}         # peers whose marker has not arrived yet
    broadcast("/marker", {"from": NODE_ID, "id": sid})  # the queues keep the order: money sent earlier arrives earlier


def start_snapshot():
    sid = uuid.uuid4().hex
    with lock:
        record(sid)
    return sid


def receive_marker(sender, sid):
    with lock:
        if sid not in snapshots:                # first marker of this snapshot
            record(sid)
        snapshots[sid]["recording"].discard(sender)     # everything the sender sent before its record has arrived


def get_snapshot(sid):
    with lock:
        s = snapshots.get(sid)
        return s and {"done": not s["recording"], "balance": s["balance"],
                      "in_flight": {peer: list(amounts) for peer, amounts in s["in_flight"].items()}}


def send_forever(peer):
    while True:
        path, body = outbox[peer].get()
        data = json.dumps(body).encode()
        while True:
            try:
                req = urllib.request.Request(f"http://{PEERS[peer]}{path}", data, {"Content-Type": "application/json"})
                with urllib.request.urlopen(req, timeout=1):
                    break
            except (OSError, http.client.HTTPException):
                time.sleep(0.2)


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def key(self):
        return urllib.parse.unquote(self.path.removeprefix("/kv/"))

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            with lock:
                messages = list(log)
            return self.reply(200, {"messages": messages})
        if self.path.startswith("/kv/"):
            with lock:
                versions = list(store.get(self.key(), []))
            return self.reply(200, {"versions": versions})
        if self.path == "/balance":
            with lock:
                amount = balance
            return self.reply(200, {"balance": amount})
        if self.path.startswith("/snapshot/"):
            snapshot = get_snapshot(self.path.removeprefix("/snapshot/"))
            if snapshot:
                return self.reply(200, snapshot)
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        if self.path == "/say":                 # from a client
            say(self.body()["text"])
            return self.reply(200, {"ok": True})
        if self.path == "/message":             # from another node
            receive(self.body())
            return self.reply(200, {"ok": True})
        if self.path == "/replicate":           # from another node
            body = self.body()
            with lock:
                merge(body["key"], body["version"])
            return self.reply(200, {"ok": True})
        if self.path == "/transfer":            # from a client
            body = self.body()
            if body["to"] not in PEERS:
                return self.reply(400, {"error": "unknown node"})
            transfer(body["to"], body["amount"])
            return self.reply(200, {"ok": True})
        if self.path == "/money":               # from another node
            body = self.body()
            receive_money(body["from"], body["number"], body["amount"])
            return self.reply(200, {"ok": True})
        if self.path == "/snapshot":            # from a client
            return self.reply(200, {"id": start_snapshot()})
        if self.path == "/marker":              # from another node
            body = self.body()
            receive_marker(body["from"], body["id"])
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            body = self.body()
            write(self.key(), body["value"], body.get("context") or {})
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


for p in PEERS:
    threading.Thread(target=send_forever, args=(p,), daemon=True).start()
ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
