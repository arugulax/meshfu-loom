"""Nomad Network pages: browse the pages and files that Nomad Network nodes serve.

Nodes are heard from their announces. A page or file is asked for over a link; the answer arrives later, as a
"pages.answer" event, and is also kept for asking again by number (GET /answer/<n>)."""
import os, re, threading, time

from fastapi import HTTPException
from pydantic import BaseModel

PLUGIN = {"requires": ["files:write", "network:raw"], "id": "pages", "title": "Pages (Nomad Network)", "description": "Browse pages and download files from Nomad Network nodes.",
          "panel": "pages.html"}
MAX_FILE = 10 * 1024 * 1024
MAX_PAGE = 400_000


class Ask(BaseModel):
    node: str
    path: str = "/page/index.mu"
    fields: dict | None = None


class Pages:
    def __init__(self, loom):
        self.loom, self.RNS = loom, loom.RNS
        self.nodes, self.links, self.answers, self.n = {}, {}, {}, 0
        self.lock = threading.Lock()
        loom.RNS.Transport.register_announce_handler(self)
        r = loom.router
        r.add_api_route("/nodes", self.list_nodes, methods=["GET"])
        r.add_api_route("/ask", self.ask, methods=["POST"])
        r.add_api_route("/answer/{n}", self.answer, methods=["GET"])

    aspect_filter = "nomadnetwork.node"

    def received_announce(self, destination_hash, announced_identity, app_data):
        try:
            name = app_data.decode("utf-8", "replace")[:60] if app_data else ""
        except Exception:
            name = ""
        hops = self.RNS.Transport.hops_to(destination_hash)
        h = destination_hash.hex()
        self.nodes[h] = {"hash": h, "name": name or h[:8], "t": time.time(), "hops": hops if hops < 128 else None}
        self.loom.emit("node", self.nodes[h])

    def list_nodes(self):
        """Nomad Network nodes heard, newest first."""
        return sorted(self.nodes.values(), key=lambda n: -n["t"])

    def answer(self, n: int):
        """An answer kept from an earlier ask."""
        if n not in self.answers:
            raise HTTPException(404, "No such answer (it may not have arrived yet).")
        return self.answers[n]

    def ask(self, body: Ask):
        """Ask a node for a page or a file. Returns {"ask": n}; the answer comes as a pages.answer event."""
        RNS, node, path = self.RNS, body.node.lower(), body.path or "/page/index.mu"
        if not re.fullmatch(r"[0-9a-f]{32}", node):
            raise HTTPException(400, "Not a Reticulum address.")
        if not re.fullmatch(r"/(page|file)/[A-Za-z0-9_./ -]{1,200}", path) or ".." in path:
            raise HTTPException(400, "Not a page or file address.")
        dest_hash = bytes.fromhex(node)
        ident = RNS.Identity.recall(dest_hash)
        if ident is None:
            RNS.Transport.request_path(dest_hash)
            raise HTTPException(409, "That node's key is not known yet; it has been asked for. Try again in a moment.")
        with self.lock:
            self.n += 1
            n = self.n
        data = {str(k)[:40]: str(v)[:500] for k, v in (body.fields or {}).items()} or None

        def done(result):
            result.update({"ask": n, "node": node, "path": path, "t": time.time()})
            self.answers[n] = result
            while len(self.answers) > 50:
                self.answers.pop(min(self.answers))
            self.loom.emit("answer", result)

        def got(receipt):
            r = receipt.response
            try:
                # a file comes in one of three forms: a stream with {"name"} as the receipt's metadata (Nomad Network
                # now), [data, {"name"}], or [name, data] (older nodes)
                name, data, meta = None, None, getattr(receipt, "metadata", None)
                if hasattr(r, "read"):
                    data = r.read(MAX_FILE + 1)
                    name = (meta or {}).get("name") if isinstance(meta, dict) else None
                elif isinstance(r, (list, tuple)) and len(r) == 2 and isinstance(r[1], dict) and isinstance(r[0], (bytes, bytearray)):
                    data, name = bytes(r[0]), r[1].get("name")
                elif isinstance(r, (list, tuple)) and len(r) == 2 and isinstance(r[1], (bytes, bytearray)):
                    name, data = r[0], bytes(r[1])
                if data is not None:
                    if len(data) > MAX_FILE:
                        return done({"ok": False, "error": "That file is larger than 10 MB."})
                    name = name.decode("utf-8", "replace") if isinstance(name, (bytes, bytearray)) else str(name or path.rsplit("/", 1)[-1])
                    f = self.loom.engine._put_file("p%013x-0" % (int(time.time() * 1000) & 0xfffffffffffff), name, data)
                    done({"ok": True, "file": f})
                elif isinstance(r, (bytes, bytearray)):
                    done({"ok": True, "text": bytes(r[:MAX_PAGE]).decode("utf-8", "replace")})
                else:
                    done({"ok": False, "error": "Page not found on that node."})
            except Exception as e:
                done({"ok": False, "error": str(e)[:200]})

        def ask_it(link):
            link.request(path, data=data, response_callback=got, failed_callback=lambda r: done({"ok": False, "error": "The node did not answer."}), timeout=60)

        link = self.links.get(node)
        if link is not None and link.status == RNS.Link.ACTIVE:
            ask_it(link)
        else:
            dest = RNS.Destination(ident, RNS.Destination.OUT, RNS.Destination.SINGLE, "nomadnetwork", "node")
            link = self.links[node] = RNS.Link(dest, established_callback=ask_it, closed_callback=lambda l: self.links.pop(node, None))

            def give_up():
                if link.status != RNS.Link.ACTIVE and self.links.get(node) is link:
                    self.links.pop(node, None)
                    link.teardown()
                    done({"ok": False, "error": "Could not set up a link to that node."})
            t = threading.Timer(45, give_up)
            t.daemon = True
            t.start()
        return {"ask": n}


def setup(loom):
    return Pages(loom)
