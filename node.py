"""An in-memory distributed node for CDC Lab 2."""
import json
import os
import queue
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import URLError
from urllib.request import Request, build_opener, ProxyHandler


def covers(clock, other):
    """True when clock is equal to or causally after other."""
    return all(clock.get(name, 0) >= count for name, count in other.items())


class Node:
    def __init__(self, name, peers):
        self.name = name
        self.peers = peers
        self.guard = threading.RLock()
        self.lamport = 0
        self.vector = {}
        self.log = []
        self.delivered = set()
        self.seen = {}
        self.waiting = {}
        self.versions = {}
        self.key_counter = {}
        # One FIFO channel per destination, shared by transfers and markers.
        self.outgoing = {peer: queue.Queue() for peer in peers}
        for peer in peers:
            threading.Thread(target=self._send_loop, args=(peer,), daemon=True).start()

    def _send_loop(self, peer):
        """Retry the current packet until acknowledged; do not reorder it."""
        opener = build_opener(ProxyHandler({}))
        mailbox = self.outgoing[peer]
        while True:
            packet = mailbox.get()
            url = f"http://{self.peers[peer]}/internal"
            request = Request(url, json.dumps(packet).encode(),
                              {"Content-Type": "application/json"}, method="POST")
            while True:
                try:
                    with opener.open(request, timeout=1) as response:
                        response.read()
                    break
                except (URLError, OSError):
                    time.sleep(0.1)
            mailbox.task_done()

    def broadcast(self, packet):
        for mailbox in self.outgoing.values():
            mailbox.put(packet)

    # Parts 1-3: chat clocks and causal delivery
    def say(self, text):
        self.lamport += 1
        self.vector[self.name] = self.vector.get(self.name, 0) + 1
        entry = {"text": text, "from": self.name, "lamport": self.lamport,
                 "vc": self.vector.copy()}
        packet = {"type": "chat", "id": uuid.uuid4().hex, "entry": entry,
                  "seen": self.seen.copy()}
        self._append_chat(packet)
        self.broadcast(packet)

    def _append_chat(self, packet):
        entry = packet["entry"]
        self.log.append(entry)
        self.delivered.add(packet["id"])
        origin = entry["from"]
        self.seen[origin] = self.seen.get(origin, 0) + 1

    def _receive_chat(self, packet):
        mid = packet["id"]
        if mid in self.delivered or mid in self.waiting:
            return
        self.waiting[mid] = packet
        # A newly delivered packet may unblock several other packets.
        while True:
            ready = next((p for p in self.waiting.values()
                          if covers(self.seen, p["seen"])), None)
            if ready is None:
                return
            del self.waiting[ready["id"]]
            entry = ready["entry"]
            self.lamport = max(self.lamport, entry["lamport"]) + 1
            for name, count in entry["vc"].items():
                self.vector[name] = max(self.vector.get(name, 0), count)
            self.vector[self.name] = self.vector.get(self.name, 0) + 1
            self._append_chat(ready)

    # Part 4: each key has its own version clocks, independent of chat.
    def _merge(self, key, incoming):
        existing = self.versions.get(key, [])
        if any(covers(v["vc"], incoming["vc"]) for v in existing):
            return                    # duplicate or obsolete version
        survivors = [v for v in existing if not covers(incoming["vc"], v["vc"])]
        self.versions[key] = survivors + [incoming]

    def put(self, key, value, context):
        clock = dict(context)
        counter = max(self.key_counter.get(key, 0), clock.get(self.name, 0)) + 1
        clock[self.name] = counter
        self.key_counter[key] = counter
        version = {"value": value, "vc": clock}
        self._merge(key, version)
        self.broadcast({"type": "version", "key": key, "version": version})

    def receive(self, packet):
        kind = packet["type"]
        if kind == "chat":
            self._receive_chat(packet)
        elif kind == "version":
            self._merge(packet["key"], packet["version"])
        else:
            raise ValueError("unknown packet type")


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, payload):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))) or b"{}")

    def dispatch(self):
        node = self.server.node
        method, path = self.command, self.path
        data = self.body() if method in ("POST", "PUT") else {}
        # Protect shared state and queue ordering; no network calls under lock.
        with node.guard:
            if method == "GET" and path == "/health":
                return 200, {"node": node.name}
            if method == "GET" and path == "/log":
                return 200, {"messages": list(node.log)}
            if method == "POST" and path == "/say":
                node.say(data["text"])
                return 200, {"ok": True}
            if method == "POST" and path == "/internal":
                node.receive(data)
                return 200, {"ok": True}
            if path.startswith("/kv/") and method == "GET":
                return 200, {"versions": list(node.versions.get(path[4:], []))}
            if path.startswith("/kv/") and method == "PUT":
                node.put(path[4:], data["value"], data.get("context", {}))
                return 200, {"ok": True}
            return 404, {"error": "not implemented"}

    def handle_request(self):
        try:
            status, content = self.dispatch()
        except (ValueError, TypeError, KeyError) as exc:
            status, content = 400, {"error": str(exc)}
        self.reply(status, content)

    do_GET = do_POST = do_PUT = handle_request

    def log_message(self, *_args):
        pass


def make_server(node, address=("0.0.0.0", 8000)):
    server = ThreadingHTTPServer(address, Handler)
    server.node = node
    return server


if __name__ == "__main__":
    peers = {p.split(":")[0]: p for p in os.environ["PEERS"].split(",") if p}
    make_server(Node(os.environ["NODE_ID"], peers)).serve_forever()
