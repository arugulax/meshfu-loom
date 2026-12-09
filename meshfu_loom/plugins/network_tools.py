"""Network tools: the way to a destination and how far it is, a probe that measures the way end to end, the
routing table, interface counters, and the stream of announces heard, each with what it means in plain words."""
import collections, re, threading, time

PLUGIN = {"requires": ["settings:read", "network:raw"], "id": "network_tools", "title": "Network tools",
          "description": "Paths, probes, the routing table, interface counters and the announces heard.", "panel": "network_tools.html"}

HASH = re.compile(r"^[0-9a-f]{32}$")
KNOWN = (("lxmf", "delivery"), ("lxmf", "propagation"), ("nomadnetwork", "node"), ("rrc", "hub"), ("lxst", "telephony"),
         ("rnstransport", "probe"), ("rnsh",), ("rncp", "receive"))
WHAT = {"lxmf.delivery": "a person (LXMF messages)", "lxmf.propagation": "a propagation node (keeps messages)",
        "nomadnetwork.node": "a Nomad Network node (pages and files)", "rrc.hub": "a chat hub (rooms)",
        "lxst.telephony": "a phone (LXST voice calls)", "rnstransport.probe": "a router's probe responder",
        "rnsh": "a remote shell", "rncp.receive": "a file receiver (rncp)"}
KEEP = 500


class Tools:
    aspect_filter = None                          # every announce
    receive_path_responses = False

    def __init__(self, loom):
        self.loom, self.RNS, self.engine = loom, loom.RNS, loom.engine
        self.heard = collections.deque(maxlen=KEEP)
        self.lock = threading.Lock()
        self.RNS.Transport.register_announce_handler(self)
        r = loom.router
        for path, fn, methods in (("/status", self.status, ["GET"]), ("/paths", self.paths, ["GET"]), ("/path/{dest}", self.path, ["GET"]),
                                  ("/path/{dest}/request", self.request, ["POST"]), ("/probe/{dest}", self.probe, ["POST"]),
                                  ("/announces", self.announces, ["GET"])):
            r.add_api_route(path, fn, methods=methods)

    def _dest(self, dest):
        d = str(dest or "").strip().lower()
        if not HASH.match(d):
            raise self.engine.Error("A destination is 32 hex digits.")
        return d

    def _aspect(self, dest_hash, identity):
        if identity is None:
            return None
        for parts in KNOWN:
            try:
                if self.RNS.Destination.hash(identity, *parts) == dest_hash:
                    return ".".join(parts)
            except Exception:
                pass
        return None

    def received_announce(self, destination_hash, announced_identity, app_data):
        try:
            aspect = self._aspect(destination_hash, announced_identity)
            name = None
            if app_data:
                if aspect == "lxmf.delivery":
                    name = self.loom.LXMF.display_name_from_app_data(app_data)
                elif aspect in ("nomadnetwork.node", None):
                    name = app_data.decode("utf-8", "replace")[:60] if all(32 <= b < 127 or b > 127 for b in app_data[:60]) else None
            hops = self.RNS.Transport.hops_to(destination_hash)
            iface = self.RNS.Transport.next_hop_interface(destination_hash)
            row = {"t": time.time(), "hash": destination_hash.hex(), "aspect": aspect, "what": WHAT.get(aspect, "something else"),
                   "name": (name or "")[:60] or None, "hops": hops if hops < 128 else None, "via": getattr(iface, "name", None)}
            with self.lock:
                self.heard.appendleft(row)
            self.loom.emit("announce", row)
        except Exception:
            pass

    # ---- API
    def status(self):
        """Interfaces with traffic, the routing table's size by distance, and what this node does for others."""
        stats = self.engine.rns.get_interface_stats() or {}
        ifaces = []
        for i in stats.get("interfaces", []):
            ifaces.append({k: i.get(k) for k in ("name", "short_name", "type", "status", "mode", "rxb", "txb", "rxs", "txs", "bitrate",
                                                  "clients", "peers", "announce_queue", "held_announces", "airtime_short",
                                                  "airtime_long", "channel_load_short", "channel_load_long", "noise_floor",
                                                  "battery_percent", "i2p_b32", "i2p_connectable")})
        table = self.engine.rns.get_path_table() or []
        by_hops = collections.Counter(min(int(e["hops"]), 8) for e in table)
        return {"interfaces": ifaces, "rxb": stats.get("rxb"), "txb": stats.get("txb"), "transport": bool(self.engine.settings["transport"]),
                "paths": len(table), "paths_by_hops": {("8+" if h == 8 else str(h)): n for h, n in sorted(by_hops.items())},
                "transport_id": (stats.get("transport_id") or b"").hex() if isinstance(stats.get("transport_id"), bytes) else None}

    def paths(self, max_hops: int | None = None, limit: int = 300):
        """The routing table: each destination with its hops, the interface it is reached through, and when it expires."""
        out = []
        for e in sorted(self.engine.rns.get_path_table(max_hops) or [], key=lambda e: (e["hops"], -e["timestamp"]))[:min(int(limit), 2000)]:
            out.append({"hash": e["hash"].hex(), "hops": e["hops"], "via": e["via"].hex() if isinstance(e["via"], bytes) else None,
                        "interface": e["interface"], "t": e["timestamp"], "expires": e["expires"]})
        return {"paths": out}

    def path(self, dest: str):
        """The way to one destination, if known."""
        RNS, d = self.RNS, bytes.fromhex(self._dest(dest))
        if not RNS.Transport.has_path(d):
            return {"known": False, "text": "No path is known. Ask for one; the answer comes from the network if anyone knows it."}
        hops = RNS.Transport.hops_to(d)
        iface = RNS.Transport.next_hop_interface(d)
        nh = RNS.Transport.next_hop(d)
        return {"known": True, "hops": hops, "interface": getattr(iface, "name", None), "next_hop": nh.hex() if nh else None,
                "bitrate": RNS.Transport.next_hop_interface_bitrate(d), "key_known": RNS.Identity.recall(d) is not None,
                "text": "%d hop%s away, through %s." % (hops, "" if hops == 1 else "s", getattr(iface, "name", "?"))}

    def request(self, dest: str):
        """Ask the network for the way to a destination."""
        self.RNS.Transport.request_path(bytes.fromhex(self._dest(dest)))
        return {"asked": True}

    def probe(self, dest: str, aspect: str = "lxmf.delivery", wait: float = 30.0):
        """Measure the way to a destination end to end: a short link is set up and taken down again. Gives the round
        trip time and the speed the link was set up at (the slowest hop decides it)."""
        RNS, d = self.RNS, bytes.fromhex(self._dest(dest))
        parts = [p for p in str(aspect).split(".") if p]
        if not parts or not all(re.match(r"^[a-z0-9_]{1,32}$", p) for p in parts):
            raise self.engine.Error("An aspect reads like lxmf.delivery.")
        ident = RNS.Identity.recall(d)
        if ident is None:
            RNS.Transport.request_path(d)
            raise self.engine.Error("This destination's key is not known yet: it has not been heard. A path was asked for; try again shortly.")
        out = RNS.Destination(ident, RNS.Destination.OUT, RNS.Destination.SINGLE, *parts)
        if out.hash != d:
            raise self.engine.Error("That destination is not a %s destination." % aspect)
        done, t0 = threading.Event(), time.time()
        link = RNS.Link(out, established_callback=lambda l: done.set(), closed_callback=lambda l: done.set())
        done.wait(max(5.0, min(float(wait), 120.0)))
        took = time.time() - t0
        if link.status != RNS.Link.ACTIVE:
            try:
                link.teardown()
            except Exception:
                pass
            return {"ok": False, "text": "No answer within %.0f seconds." % took}
        rtt, rate = link.rtt, link.get_establishment_rate()
        hops = RNS.Transport.hops_to(d)
        link.teardown()
        return {"ok": True, "rtt_ms": round(rtt * 1000) if rtt else None, "rate_bps": round(rate) if rate else None, "hops": hops,
                "text": "Answered in %d ms over %d hop%s%s." % (round((rtt or took) * 1000), hops, "" if hops == 1 else "s",
                                                                ", about %s bit/s" % _rate(rate) if rate else "")}

    def announces(self, limit: int = 200, aspect: str | None = None):
        with self.lock:
            rows = [r for r in self.heard if not aspect or r["aspect"] == aspect]
        return {"announces": rows[:min(int(limit), KEEP)]}

    def stop(self):
        try:
            self.RNS.Transport.deregister_announce_handler(self)
        except Exception:
            pass


def _rate(bps):
    return "%.1f k" % (bps / 1000) if bps >= 1000 else "%d" % bps


def setup(loom):
    return Tools(loom)
