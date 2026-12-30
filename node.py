"""One node. Start from this file or replace it: any language is fine, only the HTTP API counts."""
import http.client
import json
import os
import queue
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",")

lock = threading.Lock()                         # protects the variables below: requests run in parallel threads
clock = 0                                       # Lamport clock of this node
vc = {}                                         # vector clock: events per node, a missing node counts as 0
log = []                                        # messages in the order this node received them
shown = {}                                      # how many messages from each node are in the log
waiting = []                                    # messages that arrived before something their sender had seen
received = set()                                # (from, lamport) of messages from other nodes, to ignore duplicates
outbox = {peer: queue.Queue() for peer in PEERS}        # one queue per peer: a cut peer does not delay the other


def say(text):
    global clock
    with lock:
        clock += 1
        vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
        # dict(vc) is a copy: the message keeps the clock of this moment when vc changes later
        message = {"text": text, "from": NODE_ID, "lamport": clock, "vc": dict(vc),
                   "seen": dict(shown)}         # what was in our log before this message
        log.append(message)
        shown[NODE_ID] = shown.get(NODE_ID, 0) + 1
        for q in outbox.values():               # inside the lock, so every queue has the same order as the log
            q.put(message)


def receive(message):
    # A node raises its clock for every send, so sender + Lamport time identifies one message.
    key = (message["from"], message["lamport"])
    with lock:
        if key in received:                     # already shown or already waiting
            return
        received.add(key)
        waiting.append(message)
        # Showing one message can unblock others, so search again after each one.
        while (ready := next((m for m in waiting if can_show(m)), None)) is not None:
            waiting.remove(ready)
            show(ready)


def can_show(message):
    """True if our log has at least as many messages from every node as the sender had. Call with the lock held."""
    return all(shown.get(node, 0) >= count for node, count in message["seen"].items())


def show(message):
    """The receive event: update both clocks and add the message to the log. Call with the lock held."""
    global clock
    clock = max(clock, message["lamport"]) + 1
    for node, count in message["vc"].items():           # learn everything the sender knew
        vc[node] = max(vc.get(node, 0), count)
    vc[NODE_ID] = vc.get(NODE_ID, 0) + 1                # receiving is an event of this node too
    log.append(message)                         # keeps the sender's clocks
    shown[message["from"]] = shown.get(message["from"], 0) + 1


def send_forever(peer):
    while True:
        message = outbox[peer].get()
        data = json.dumps(message).encode()
        while True:
            try:
                req = urllib.request.Request(f"http://{peer}/message", data, {"Content-Type": "application/json"})
                with urllib.request.urlopen(req, timeout=1):
                    break                       # status 200: delivered
            except (OSError, http.client.HTTPException):
                time.sleep(0.2)                 # unreachable, timeout or HTTP error: try again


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

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            with lock:
                messages = list(log)
            return self.reply(200, {"messages": messages})
        self.reply(404, {"error": "not implemented"})       # TODO: /kv/<key> (Part 4)

    def do_POST(self):
        if self.path == "/say":                 # from a client
            say(self.body()["text"])
            return self.reply(200, {"ok": True})
        if self.path == "/message":             # from another node
            receive(self.body())
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        self.reply(404, {"error": "not implemented"})       # TODO: /kv/<key> (Part 4)

    def log_message(self, *args):
        pass


for p in PEERS:
    threading.Thread(target=send_forever, args=(p,), daemon=True).start()
ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
