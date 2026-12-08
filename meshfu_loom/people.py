"""People: the peers list with favorites, contacts added by hand (address cards), blocking, stamps and tickets, and
paper messages. A part of the Engine (it reads self.RNS, self.LXMF, self.router, self.dest, self.store)."""
import re, secrets, threading, time

HASH = re.compile(r"^[0-9a-f]{32}$")
KEY_HEX = re.compile(r"^[0-9a-f]{128}$")
STAMP_COSTS = (0, 8, 12, 16, 20)        # 0 = off. Each step of 4 is 16 times the work for a sender
PROBE_WAIT = 20.0                       # seconds to wait for a link that measures a path's speed


def qr_svg(data, ec="M"):
    """A QR code as an SVG document (no fixed size: it scales to its box)."""
    import qrcode, qrcode.image.svg
    levels = {"L": qrcode.constants.ERROR_CORRECT_L, "M": qrcode.constants.ERROR_CORRECT_M}
    qr = qrcode.QRCode(error_correction=levels[ec], border=2, image_factory=qrcode.image.svg.SvgPathFillImage)
    qr.add_data(data)
    qr.make(fit=True)
    return qr.make_image().to_string(encoding="unicode")


class People:
    # ---- peers -------------------------------------------------------------------------------------------------
    def peers_view(self, q=None, favorites=False, limit=500):
        """Peers heard or added, favorites first, with what this node knows about reaching each."""
        out = []
        for p in self.store.peers(q, favorites, limit):
            try:
                dh = bytes.fromhex(p["hash"])
                p["stamp_cost"] = self.router.get_outbound_stamp_cost(dh)
                p["ticket"] = self.router.get_outbound_ticket(dh) is not None
                p["path"] = bool(self.RNS.Transport.has_path(dh))
                p["key_known"] = self.RNS.Identity.recall(dh) is not None
            except Exception:
                pass
            out.append(p)
        return out

    def set_favorite(self, address, on):
        address = self._address(address)
        if not self.store.peer(address):
            raise self.Error("No peer with that address.", status=404)
        return self.store.set_favorite(address, on)

    def forget_peer(self, address):
        self.store.forget_peer(self._address(address))

    def _address(self, text):
        a = str(text or "").strip().lower()
        if not HASH.match(a):
            raise self.Error("Not a Reticulum address (32 hex digits).")
        return a

    # ---- address cards -----------------------------------------------------------------------------------------
    def card(self):
        """This node's address card: lxma://<address>:<public key>, the form MeshChatX shares and reads, as text and QR."""
        uri = "lxma://%s:%s" % (self.address, self.identity.get_public_key().hex())
        return {"address": self.address, "name": self.settings["name"], "uri": uri, "svg": qr_svg(uri)}

    def add_contact(self, text, name=None):
        """Add a peer from an address card (lxma://address:key), an lxmf:// link or a bare address. With the key, messages
        can go to it before it is ever heard; with only the address, its key is asked for on the network."""
        RNS = self.RNS
        raw = str(text or "").strip()
        low = raw.lower()
        name = str(name or "").strip()[:60] or None
        if name and any(ord(c) < 32 for c in name):
            raise self.Error("The name has characters that cannot be used.")
        key = None
        if low.startswith("lxma://"):
            body = low[7:]
            if ":" not in body:
                raise self.Error("An address card reads lxma://<address>:<key>.")
            addr, key_hex = (s.strip() for s in body.split(":", 1))
            if not HASH.match(addr) or not KEY_HEX.match(key_hex):
                raise self.Error("That address card is not complete.")
            key = bytes.fromhex(key_hex)
        else:
            addr = re.sub(r"^(lxmf://|lxmf@)", "", low).strip("/ <>")
            if not HASH.match(addr):
                raise self.Error("Give an address card (lxma://...) or an address of 32 hex digits.")
        if addr == self.address:
            raise self.Error("That is this node's own address.")
        if self.store.blocked(addr):
            raise self.Error("That address is blocked. Unblock it first.")
        ident_hex = None
        if key:
            ident = RNS.Identity(create_keys=False)
            try:
                ident.load_public_key(key)
            except Exception:
                raise self.Error("The key on that card could not be read.")
            if RNS.Destination.hash(ident, "lxmf", "delivery").hex() != addr:
                raise self.Error("The key on that card does not belong to its address.")
            RNS.Identity.remember(None, bytes.fromhex(addr), key, None)
            ident_hex = ident.hash.hex()
            if self.store.blocked_identity(ident_hex):
                raise self.Error("That person is blocked. Unblock them first.")
        else:
            RNS.Transport.request_path(bytes.fromhex(addr))
        row = self.store.add_contact(addr, name, ident_hex)
        self.emit("peer", row)
        return row

    # ---- blocking ----------------------------------------------------------------------------------------------
    def block(self, address, reason=""):
        """Ignore a person: their messages are dropped, their announces and paths too (Reticulum's blackhole, which
        covers every address of that identity)."""
        address = self._address(address)
        if address == self.address:
            raise self.Error("That is this node's own address.")
        dh = bytes.fromhex(address)
        ident = self.RNS.Identity.recall(dh)
        ident_hex = ident.hash.hex() if ident else None
        p = self.store.peer(address) or {}
        self.store.block(address, ident_hex or p.get("identity"), p.get("name"), str(reason or "")[:200])
        self._apply_block(address, ident_hex or p.get("identity"))
        self.emit("blocked", {"address": address})
        return self.store.blocked(address)

    def _apply_block(self, address, ident_hex):
        self.router.ignore_destination(bytes.fromhex(address))
        if ident_hex:
            self.RNS.Transport.blackhole_identity(bytes.fromhex(ident_hex), reason="blocked in MeshFu Loom")

    def unblock(self, address):
        address = self._address(address)
        row = self.store.unblock(address)
        if not row:
            raise self.Error("That address is not blocked.", status=404)
        self.router.unignore_destination(bytes.fromhex(address))
        if row.get("identity") and not self.store.blocked_identity(row["identity"]):
            self.RNS.Transport.unblackhole_identity(bytes.fromhex(row["identity"]))
        self.emit("unblocked", {"address": address})
        return {"ok": True}

    def blocked(self):
        return self.store.blocked()

    def _reapply_blocks(self):
        for b in self.store.blocked():
            try:
                self._apply_block(b["address"], b.get("identity"))
            except Exception as e:
                self.emit("log", {"level": "warning", "text": "block not applied: %s" % e})

    def _is_blocked(self, address, ident_hex=None):
        row = self.store.blocked(address) or (self.store.blocked_identity(ident_hex) if ident_hex else None)
        if row and ident_hex and not row.get("identity"):          # learned the identity behind a blocked address
            self.store.block(address, ident_hex, row.get("name"), row.get("reason") or "")
            self._apply_block(address, ident_hex)
        return bool(row)

    # ---- stamps and tickets ------------------------------------------------------------------------------------
    def stamps(self):
        cost = int(self.settings["stamp_cost"] or 0)
        return {"cost": cost, "choices": list(STAMP_COSTS), "enforced": cost > 0,
                "explain": "Senders who are not known to this node must do some work (a stamp) before their message is "
                           "accepted. People this node has written to get a ticket and skip it."}

    def set_stamp_cost(self, cost):
        try:
            cost = int(cost)
        except (TypeError, ValueError):
            raise self.Error("The stamp cost is a number.")
        if cost not in STAMP_COSTS:
            raise self.Error("The stamp cost is one of %s." % ", ".join(str(c) for c in STAMP_COSTS))
        self.settings.update(stamp_cost=cost)
        self._apply_stamp_cost()
        self.announce()                       # senders learn the cost from the announce
        return self.stamps()

    def _apply_stamp_cost(self):
        cost = int(self.settings["stamp_cost"] or 0)
        self.router.set_inbound_stamp_cost(self.dest.hash, cost or None)
        if cost:
            self.router.enforce_stamps()
        else:
            self.router.ignore_stamps()

    # ---- paper messages ----------------------------------------------------------------------------------------
    def paper(self, peer, text, title=""):
        """A message as an encrypted lxm:// link and QR code, to print or show: for when there is no network.
        Only the recipient can read it; whoever scans it can carry it to a node that forwards it."""
        RNS, LXMF = self.RNS, self.LXMF
        peer = self._address(peer)
        text, title = str(text or ""), str(title or "")[:100]
        if not text.strip():
            raise self.Error("Nothing to send.")
        ident = RNS.Identity.recall(bytes.fromhex(peer))
        if ident is None:
            raise self.Error("This peer's key is not known yet: a paper message is locked to it. Wait until it is heard, "
                             "or add its address card.")
        dest = RNS.Destination(ident, RNS.Destination.OUT, RNS.Destination.SINGLE, "lxmf", "delivery")
        msg = LXMF.LXMessage(dest, self.dest, text, title, desired_method=LXMF.LXMessage.PAPER)
        try:
            msg.pack()
        except Exception as e:
            raise self.Error("The message could not be made: %s" % e)
        if msg.paper_packed is None:
            raise self.Error("The message is too long for a paper message (about %d characters fit)." % (LXMF.LXMessage.PAPER_MDU - 120))
        uri = msg.as_uri()
        row = self.store.add_message({"hash": msg.hash.hex(), "peer": peer, "dir": "out", "t": time.time(), "title": title,
                                      "content": text, "state": "paper", "method": "paper", "progress": 1.0, "attempts": 1})
        self.emit("message", row)
        return {"message": row, "uri": uri, "svg": qr_svg(uri, "L")}

    def read_paper(self, uri):
        """Take in a paper message (lxm://...). One for this node appears with the other messages."""
        uri = re.sub(r"\s+", "", str(uri or ""))
        if not uri.lower().startswith("lxm://"):
            raise self.Error("A paper message starts with lxm://")
        result = self.router.ingest_lxm_uri(uri, signal_local_delivery="delivered", signal_duplicate="duplicate")
        if result == "delivered":
            return {"result": "delivered", "text": "The message was for this node and is now with the others."}
        if result == "duplicate":
            return {"result": "duplicate", "text": "This message was taken in before."}
        if result is True:
            return {"result": "not_for_us", "text": "The message is for someone else. This node does not host a "
                                                    "propagation node, so it cannot keep it for them."}
        raise self.Error("That paper message could not be read.")

    # ---- how fast is the way to a peer -------------------------------------------------------------------------
    def path_rate(self, dest_hash, probe=True):
        """The slowest speed known on the way to a peer, in bit/s, or None. The first hop's speed is not enough: a
        fast link to a RadioHead may lead on over LoRa. A link to the peer measures the whole way, so an open one is
        read, and when the peer is further than one hop a short-lived one is set up to measure it."""
        RNS = self.RNS
        if not RNS.Transport.has_path(dest_hash):
            return None
        rates = [RNS.Transport.next_hop_interface_bitrate(dest_hash)]
        link = getattr(self.router, "direct_links", {}).get(dest_hash)
        if link is not None:
            rates.append(link.get_establishment_rate())
        elif probe and RNS.Transport.hops_to(dest_hash) > 1:
            rates.append(self._probe_rate(dest_hash))
        rates = [r for r in rates if r]
        return min(rates) if rates else None

    def _probe_rate(self, dest_hash):
        RNS = self.RNS
        ident = RNS.Identity.recall(dest_hash)
        if ident is None:
            return None
        dest = RNS.Destination(ident, RNS.Destination.OUT, RNS.Destination.SINGLE, "lxmf", "delivery")
        done = threading.Event()
        link = RNS.Link(dest, established_callback=lambda l: done.set(), closed_callback=lambda l: done.set())
        done.wait(PROBE_WAIT)
        rate = link.get_establishment_rate() if link.status == RNS.Link.ACTIVE else None
        try:
            link.teardown()
        except Exception:
            pass
        return rate
