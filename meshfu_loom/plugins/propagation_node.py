"""Propagation node: this node keeps messages for people who are not reachable, until they collect them, and swaps
them with other propagation nodes. The same as running lxmd, inside Loom; Sideband, MeshChat and Nomad Network users
can choose it as their propagation node.

Settings (this plugin's own, changed without a restart): a name, a storage limit, whether to peer with other
propagation nodes found on the network (and how far away), nodes to always peer with, whether to take messages from
those only, and how often to announce."""
import json, os, threading, time

PLUGIN = {"requires": ["settings:read", "network:raw", "propagation:manage"], "id": "propagation_node", "title": "Propagation node",
          "description": "Keep messages for people who are offline until they collect them (the area's mailbox), "
                         "and swap them with other propagation nodes.", "panel": "propagation_node.html"}

DEFAULTS = {"name": "", "storage_mb": 500, "autopeer": True, "autopeer_maxdepth": 4, "static_peers": [],
            "from_static_only": False, "announce_every_min": 360}


def _hex(v):
    if isinstance(v, bytes):
        return v.hex()
    if isinstance(v, dict):
        return {_hex(k): _hex(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [_hex(x) for x in v]
    return v


class Node:
    def __init__(self, loom):
        self.loom, self.router, self.RNS = loom, loom.engine.router, loom.RNS
        self.path = os.path.join(loom.data_dir, "settings.json")
        self.cfg = dict(DEFAULTS)
        if os.path.isfile(self.path):
            with open(self.path, encoding="utf-8") as fh:
                self.cfg.update({k: v for k, v in json.load(fh).items() if k in DEFAULTS})
        self.running = True
        self.apply(first=True)
        self.router.enable_propagation()
        self.router.announce_propagation_node()
        r = loom.router
        r.add_api_route("/status", self.status, methods=["GET"])
        r.add_api_route("/settings", self.set, methods=["PUT"])
        r.add_api_route("/announce", self.announce, methods=["POST"])
        threading.Thread(target=self._timer, daemon=True, name="loom-pn-announce").start()

    def apply(self, first=False):
        c, r = self.cfg, self.router
        r.name = c["name"] or ((self.loom.settings["name"] + " mailbox") if self.loom.settings["name"] else None)
        r.autopeer = bool(c["autopeer"])
        r.autopeer_maxdepth = int(c["autopeer_maxdepth"])
        r.from_static_only = bool(c["from_static_only"])
        r.static_peers = [bytes.fromhex(h) for h in c["static_peers"]]
        r.set_message_storage_limit(megabytes=int(c["storage_mb"]))
        if not first:
            for h in r.static_peers:                     # peer with the ones added now
                if h not in r.peers:
                    self.RNS.Transport.request_path(h)

    def status(self):
        st = self.router.compile_stats() or {}
        st = _hex(st)
        return {"settings": self.cfg, "address": self.router.propagation_destination.hash.hex(),
                "name": self.router.name, "stats": st}

    def set(self, body: dict):
        c = dict(self.cfg)
        bad = set(body) - set(DEFAULTS)
        if bad:
            raise self.loom.engine.Error("Unknown settings: %s." % ", ".join(sorted(bad)))
        if "name" in body:
            name = str(body["name"] or "").strip()[:40]
            if any(ord(ch) < 32 for ch in name):
                raise self.loom.engine.Error("The name has characters that cannot be used.")
            c["name"] = name
        for k, lo, hi in (("storage_mb", 1, 1_000_000), ("autopeer_maxdepth", 1, 32), ("announce_every_min", 0, 24 * 60)):
            if k in body:
                try:
                    c[k] = max(lo, min(int(body[k]), hi))
                except (TypeError, ValueError):
                    raise self.loom.engine.Error("%s is a number." % k)
        for k in ("autopeer", "from_static_only"):
            if k in body:
                c[k] = bool(body[k])
        if "static_peers" in body:
            peers = [str(h).strip().lower() for h in (body["static_peers"] or []) if str(h).strip()]
            if any(len(h) != 32 or any(ch not in "0123456789abcdef" for ch in h) for h in peers):
                raise self.loom.engine.Error("Peers are propagation node addresses of 32 hex digits.")
            c["static_peers"] = sorted(set(peers))[:64]
        self.cfg = c
        tmp = self.path + ".new"
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(c, fh, indent=1)
        os.replace(tmp, self.path)
        self.apply()
        self.router.announce_propagation_node()
        return self.status()

    def announce(self):
        self.router.announce_propagation_node()
        return {"announced": True}

    def _timer(self):
        last = time.time()
        while self.running:
            time.sleep(20)
            every = int(self.cfg["announce_every_min"])
            if every and time.time() - last > every * 60:
                last = time.time()
                try:
                    self.router.announce_propagation_node()
                except Exception:
                    pass

    def stop(self):
        self.running = False


def setup(loom):
    return Node(loom)
