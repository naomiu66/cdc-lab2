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
received = set()                                # (from, lamport) of messages from other nodes, to ignore duplicates
outbox = {peer: queue.Queue() for peer in PEERS}        # one queue per peer: a cut peer does not delay the other


def say(text):
    global clock
    with lock:
        clock += 1
        vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
        # dict(vc) is a copy: the message keeps the clock of this moment when vc changes later
        message = {"text": text, "from": NODE_ID, "lamport": clock, "vc": dict(vc)}
        log.append(message)
        for q in outbox.values():               # inside the lock, so every queue has the same order as the log
            q.put(message)


def receive(message):
    global clock
    # A node raises its clock for every send, so sender + Lamport time identifies one message.
    key = (message["from"], message["lamport"])
    with lock:
        if key in received:
            return
        received.add(key)
        clock = max(clock, message["lamport"]) + 1
        for node, count in message["vc"].items():       # learn everything the sender knew
            vc[node] = max(vc.get(node, 0), count)
        vc[NODE_ID] = vc.get(NODE_ID, 0) + 1            # receiving is an event of this node too
        log.append(message)                     # keeps the sender's clocks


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
