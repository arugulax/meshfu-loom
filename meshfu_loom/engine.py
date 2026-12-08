"""The node itself: one Reticulum instance with the interfaces in the settings, one LXMF identity in use, messages in and
out with their delivery states, peers and propagation nodes heard, and the timers that announce and collect.

Delivery follows Reticulum MeshChat and MeshChatX (their behavior, written here anew):
- a message goes over a link (direct), or in one packet (opportunistic) when no link is open and the peer's ratchet
  is known;
- one that cannot be handed over goes to the chosen propagation node, if any (LXMF does not do this by itself);
- a failed one is tried again, with its first timestamp so it keeps its identity, when the peer announces again;
- one to a peer whose key is not known yet waits, and goes as soon as the peer is heard.
Replies and reactions use LXMF's own fields (FIELD_REPLY_TO, FIELD_REPLY_QUOTE, FIELD_REACTION), as Sideband and
MeshChatX do."""
import base64, os, re, secrets, socket, threading, time
from concurrent.futures import ThreadPoolExecutor

from . import interfaces as ifs
from .people import People
from .sharing import Sharing

MAX_ATTEMPTS = 3                  # automatic tries of a failed message
RESEND_WINDOW = 7 * 86400         # older failed messages are not tried again by themselves
RECEIVE_LIMIT_KB = 10 * 1024      # largest message accepted (MeshChatX raises LXMF's 1 MB the same way)
MAX_SEND = 10 * 1024 * 1024       # largest message sent
SLOW_BPS = 100_000                # a path slower than this is a radio path ...
SLOW_MAX = 64 * 1024              # ... over which more than this needs the sender to insist
MAX_FILES = 8
HASH = re.compile(r"^[0-9a-f]{32}$")
MSG_HASH = re.compile(r"^[0-9a-f]{64}$")
TERMINAL = ("delivered", "failed", "rejected", "cancelled", "stored")


class LoomError(Exception):
    def __init__(self, text, code="error", status=400):
        super().__init__(text)
        self.code, self.status = code, status


def safe_name(name):
    name = re.sub(r"[^A-Za-z0-9._ -]", "_", os.path.basename(str(name or "").replace("\\", "/")))[:80].strip(" .")
    return name or "file"


def size_text(n):
    return "%d bytes" % n if n < 1024 else "%.0f KB" % (n / 1024) if n < 1024 * 1024 else "%.1f MB" % (n / 1048576)


class _Heard:
    """An announce handler for one aspect."""
    def __init__(self, aspect, fn):
        self.aspect_filter, self.fn = aspect, fn

    def received_announce(self, destination_hash, announced_identity, app_data):
        try:
            self.fn(destination_hash, announced_identity, app_data)
        except Exception as e:                       # never let a bad announce reach Reticulum's thread
            print("loom: announce not read: %s" % e)


def pick_hubs(candidates, want=2, timeout=4.0):
    """The `want` hubs that accept a TCP connection fastest."""
    def probe(h):
        t0 = time.time()
        try:
            with socket.create_connection((h["host"], int(h["port"])), timeout=timeout):
                return time.time() - t0, h
        except OSError:
            return None
    with ThreadPoolExecutor(max_workers=16) as ex:
        found = sorted((r for r in ex.map(probe, candidates) if r), key=lambda r: r[0])
    return [dict(h, ms=int(dt * 1000)) for dt, h in found[:want]]


class Engine(People, Sharing):
    Error = LoomError

    def __init__(self, data_dir, settings, store, emit):
        self.dir, self.settings, self.store, self.emit = data_dir, settings, store, emit
        self.started_t = None
        self.inflight = {}                        # hash -> LXMessage still on its way
        self.seen_state = {}
        self.lock = threading.RLock()
        self.running = False
        self.plugins = None
        self.notes = []                           # things worth telling the user at start (hubs chosen, interfaces off)
        for d in ("identities", "rns", "lxmf", "files"):
            os.makedirs(os.path.join(data_dir, d), mode=0o700, exist_ok=True)

    # ---- start -------------------------------------------------------------------------------------------------
    def prepare_interfaces(self):
        """Before Reticulum starts: add public hubs when the public network is on and none are set, drop them when off."""
        s = self.settings
        ifaces = [i for i in s["interfaces"] if s["public"] or i.get("origin") != "public"]
        if s["public"] and not any(i.get("origin") == "public" for i in ifaces):
            chosen = pick_hubs(ifs.hubs())
            for h in chosen:
                name = "Public: " + re.sub(r"[^A-Za-z0-9 ._()-]", "", h["name"])[:38].strip() or "hub"
                while any(i["name"].lower() == name.lower() for i in ifaces):
                    name += "+"
                ifaces.append({"name": name, "type": "TCPClientInterface", "enabled": True, "origin": "public",
                               "target_host": h["host"], "target_port": int(h["port"])})
            self.notes.append("Joined the public network through %s." % ", ".join(h["name"] for h in chosen) if chosen
                              else "No public hub answered; the public network will be tried again at the next start.")
        if ifaces != s["interfaces"]:
            s.update(interfaces=ifaces)

    def start(self):
        """Start Reticulum and LXMF. Must run on the process's main thread (Reticulum sets up signal handlers)."""
        import LXMF, RNS
        self.RNS, self.LXMF = RNS, LXMF
        self.prepare_interfaces()
        rnsdir = os.path.join(self.dir, "rns")
        ifs.write_config(os.path.join(rnsdir, "config"), self.settings.values, self.settings["interfaces"],
                         "loom-" + secrets.token_hex(3))
        self.rns = RNS.Reticulum(configdir=rnsdir, loglevel=int(self.settings["loglevel"]))
        self.identity = self._load_identity()
        idhex = self.identity.hash.hex()
        self.router = LXMF.LXMRouter(identity=self.identity, storagepath=os.path.join(self.dir, "lxmf", idhex),
                                     delivery_limit=RECEIVE_LIMIT_KB)
        self.dest = self.router.register_delivery_identity(self.identity, display_name=self.settings["name"] or None,
                                                           stamp_cost=int(self.settings["stamp_cost"] or 0) or None)
        self._apply_stamp_cost()
        self._reapply_blocks()
        self.address = self.dest.hash.hex()
        self.router.register_delivery_callback(self._on_message)
        RNS.Transport.register_announce_handler(_Heard("lxmf.delivery", self._heard_peer))
        RNS.Transport.register_announce_handler(_Heard("lxmf.propagation", self._heard_store))
        pn = self.settings["propagation_node"]
        if pn and HASH.match(pn):
            self.router.set_outbound_propagation_node(bytes.fromhex(pn))
        for row in self.store.unfinished_outbound():      # what was on its way when Loom stopped: tried again when the peer is heard
            self.store.set_message(row["hash"], state="failed")
        self.started_t = time.time()
        self.running = True
        threading.Thread(target=self._watch, daemon=True, name="loom-watch").start()
        threading.Thread(target=self._timers, daemon=True, name="loom-timers").start()

    def stop(self):
        self.running = False

    # ---- identities --------------------------------------------------------------------------------------------
    def _id_path(self, h):
        if not HASH.match(h or ""):
            raise LoomError("Not an identity hash.")
        return os.path.join(self.dir, "identities", h)

    def _load_identity(self):
        RNS = self.RNS
        h = self.settings["active_identity"]
        if h and os.path.isfile(self._id_path(h)):
            return RNS.Identity.from_file(self._id_path(h))
        ident = RNS.Identity()
        self._save_identity(ident)
        self.settings.update(active_identity=ident.hash.hex())
        return ident

    def _save_identity(self, ident):
        path = self._id_path(ident.hash.hex())
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "wb") as fh:
            fh.write(ident.get_private_key())

    def identities(self):
        RNS, out = self.RNS, []
        for n in sorted(os.listdir(os.path.join(self.dir, "identities"))):
            if HASH.match(n):
                try:
                    ident = RNS.Identity.from_file(self._id_path(n))
                except Exception:
                    continue
                out.append({"identity": n, "address": RNS.Destination.hash(ident, "lxmf", "delivery").hex(),
                            "active": n == self.identity.hash.hex()})
        return out

    def new_identity(self, key_text=None):
        """A new identity, or one imported from its private key (base32 as Sideband exports it, or hex)."""
        RNS = self.RNS
        if key_text:
            raw = re.sub(r"\s+", "", str(key_text))
            data = None
            for decode in (lambda t: bytes.fromhex(t), lambda t: base64.b32decode(t.upper() + "=" * (-len(t) % 8))):
                try:
                    data = decode(raw)
                    break
                except Exception:
                    continue
            if not data or len(data) != 64:
                raise LoomError("That is not a Reticulum identity key (64 bytes, as base32 or hex).")
            ident = RNS.Identity.from_bytes(data)
            if ident is None:
                raise LoomError("That key could not be read as a Reticulum identity.")
        else:
            ident = RNS.Identity()
        self._save_identity(ident)
        return {"identity": ident.hash.hex(), "address": RNS.Destination.hash(ident, "lxmf", "delivery").hex()}

    def export_identity(self, h):
        ident = self.RNS.Identity.from_file(self._id_path(h))
        return {"identity": h, "base32": base64.b32encode(ident.get_private_key()).decode().rstrip("=")}

    def forget_identity(self, h):
        if h == self.identity.hash.hex():
            raise LoomError("The identity in use cannot be removed. Switch to another first.")
        os.remove(self._id_path(h))

    def me(self):
        return {"address": self.address, "identity": self.identity.hash.hex(), "name": self.settings["name"]}

    def set_name(self, name):
        name = str(name or "").strip()[:40]
        if any(ord(c) < 32 for c in name):
            raise LoomError("The name has characters that cannot be used.")
        self.settings.update(name=name)
        self.dest.display_name = name or None
        return self.me()

    def announce(self):
        self.router.announce(self.dest.hash)
        self.emit("announced", {"t": time.time()})

    # ---- status ------------------------------------------------------------------------------------------------
    def interface_status(self):
        RNS, out = self.RNS, []
        for i in RNS.Transport.interfaces:
            parent = getattr(i, "parent_interface", None)
            out.append({"name": getattr(i, "name", str(i)), "kind": type(i).__name__, "online": bool(getattr(i, "online", False)),
                        "rx": int(getattr(i, "rxb", 0) or 0), "tx": int(getattr(i, "txb", 0) or 0),
                        "bitrate": getattr(i, "bitrate", None), "child_of": getattr(parent, "name", None) if parent else None})
        return out

    def status(self):
        return {"me": self.me(), "running": self.running, "started_t": self.started_t, "transport": bool(self.settings["transport"]),
                "public": bool(self.settings["public"]), "interfaces": self.interface_status(), "notes": self.notes,
                "propagation": self.propagation(), "path_table": len(getattr(self.RNS.Transport, "path_table", {}) or {})}

    # ---- hearing -----------------------------------------------------------------------------------------------
    def _route(self, dest_hash):
        RNS = self.RNS
        hops = RNS.Transport.hops_to(dest_hash)
        iface = RNS.Transport.next_hop_interface(dest_hash)
        return (hops if hops < RNS.Transport.PATHFINDER_M else None), (getattr(iface, "name", None) if iface else None)

    def _heard_peer(self, dest_hash, identity, app_data):
        h = dest_hash.hex()
        if h == self.address:
            return
        ident_hex = identity.hash.hex() if identity is not None else None
        if self._is_blocked(h, ident_hex):
            return
        try:
            name = self.LXMF.display_name_from_app_data(app_data) if app_data else None
        except Exception:
            name = None
        hops, via = self._route(dest_hash)
        row = self.store.heard_peer(h, (name or "")[:60] or None, hops, via, ident_hex)
        self.emit("peer", row)
        waiting = self.store.to_resend(h, MAX_ATTEMPTS, time.time() - RESEND_WINDOW) + \
            self.store._all("SELECT hash FROM messages WHERE peer=? AND state='waiting'", (h,))
        if waiting:
            threading.Timer(2.0, self._resend_all, args=([m["hash"] for m in waiting],)).start()

    def _heard_store(self, dest_hash, identity, app_data):
        LXMF = self.LXMF
        try:
            if app_data and not LXMF.pn_announce_data_is_valid(app_data):
                return
            name = LXMF.pn_name_from_app_data(app_data) if app_data else None
        except Exception:
            name = None
        hops, via = self._route(dest_hash)
        self.store.heard_store(dest_hash.hex(), name, hops, via)
        self.emit("propagation", self.propagation())

    def _on_message(self, msg):
        try:
            LXMF = self.LXMF
            h, peer = msg.hash.hex(), msg.source_hash.hex()
            if self.store.message(h) or self._is_blocked(peer):
                return
            fields0 = msg.fields if isinstance(getattr(msg, "fields", None), dict) else {}
            if self._take_telemetry(msg, fields0, peer):          # a location or a request for ours: not a conversation
                return
            fields = msg.fields if isinstance(getattr(msg, "fields", None), dict) else {}
            text = msg.content.decode("utf-8", "replace") if isinstance(msg.content, bytes) else str(msg.content or "")
            title = msg.title.decode("utf-8", "replace") if isinstance(msg.title, bytes) else str(msg.title or "")
            row = {"hash": h, "peer": peer, "dir": "in", "t": _ts(msg.timestamp), "title": title[:200], "content": text,
                   "state": "received", "method": _method(LXMF, getattr(msg, "method", None))}
            rt = fields.get(LXMF.FIELD_REPLY_TO)
            if isinstance(rt, (bytes, bytearray)) and len(rt) in (16, 32):
                row["reply_to"] = bytes(rt).hex()
            rq = fields.get(LXMF.FIELD_REPLY_QUOTE)
            if isinstance(rq, (bytes, bytearray, str)):
                row["reply_quote"] = (rq.decode("utf-8", "replace") if not isinstance(rq, str) else rq)[:500]
            re_ = fields.get(LXMF.FIELD_REACTION)
            if isinstance(re_, dict):
                to, emo = re_.get(LXMF.REACTION_TO), re_.get(LXMF.REACTION_CONTENT)
                if isinstance(to, (bytes, bytearray)) and len(to) in (16, 32):
                    row["reaction_to"] = bytes(to).hex()
                    row["reaction"] = (emo.decode("utf-8", "replace") if isinstance(emo, (bytes, bytearray)) else str(emo or ""))[:16]
            files = self._keep_files(h, fields)
            if files:
                row["files"] = files
            row["grp"] = self._take_group(fields, peer)
            extra = {"fields": sorted(int(k) for k in fields if isinstance(k, int))}
            if not getattr(msg, "signature_validated", True):
                extra["unverified"] = True
            if getattr(msg, "stamp_checked", False):
                extra["stamp_valid"] = bool(getattr(msg, "stamp_valid", False))
            row["extra"] = extra
            hops, via = self._route(msg.source_hash)
            if not self.store.peer(peer):
                self.store.heard_peer(peer, None, hops, via, announced=False)
            saved = self.store.add_message(row)
            self.emit("message", saved)
            if self.plugins:
                self.plugins.on_message(saved, msg)
        except Exception as e:
            self.emit("log", {"level": "warning", "text": "message not read: %s" % e})

    def _keep_files(self, h, fields):
        LXMF, found = self.LXMF, []
        for item in fields.get(LXMF.FIELD_FILE_ATTACHMENTS) or []:
            if isinstance(item, (list, tuple)) and len(item) >= 2 and isinstance(item[1], (bytes, bytearray)):
                name = item[0].decode("utf-8", "replace") if isinstance(item[0], (bytes, bytearray)) else str(item[0])
                found.append(("file", name, bytes(item[1])))
        img = fields.get(LXMF.FIELD_IMAGE)
        if isinstance(img, (list, tuple)) and len(img) == 2 and isinstance(img[1], (bytes, bytearray)):
            kind = img[0].decode() if isinstance(img[0], (bytes, bytearray)) else str(img[0] or "img")
            found.append(("image", "picture." + re.sub(r"[^a-z0-9]", "", kind.lower())[:5] or "img", bytes(img[1])))
        aud = fields.get(LXMF.FIELD_AUDIO)
        if isinstance(aud, (list, tuple)) and len(aud) == 2 and isinstance(aud[1], (bytes, bytearray)):
            mode = int(aud[0]) if isinstance(aud[0], int) else 0
            found.append(("audio", "voice-note.%s" % ("ogg" if mode >= LXMF.AM_OPUS_OGG else "c2"), bytes(aud[1])))
        out = []
        for i, (kind, name, data) in enumerate(found[:MAX_FILES]):
            out.append(self._put_file("%s-%d" % (h[:16], i), name, data, kind))
        return out

    # ---- files kept --------------------------------------------------------------------------------------------
    def _put_file(self, fid, name, data, kind="file"):
        name = safe_name(name)
        fd = os.open(os.path.join(self.dir, "files", fid + "__" + name), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
        return {"id": fid, "name": name, "size": len(data), "kind": kind}

    def files(self):
        folder, out = os.path.join(self.dir, "files"), []
        for n in os.listdir(folder):
            if "__" in n:
                st = os.stat(os.path.join(folder, n))
                out.append({"id": n.split("__", 1)[0], "name": n.split("__", 1)[1], "size": st.st_size, "t": st.st_mtime})
        return sorted(out, key=lambda f: -f["t"])

    def file_path(self, fid):
        if not re.fullmatch(r"[0-9a-zA-Z]{1,32}-\d{1,2}", str(fid)):
            raise LoomError("File not found.", status=404)
        folder = os.path.join(self.dir, "files")
        for n in os.listdir(folder):
            if n.startswith(fid + "__"):
                return os.path.join(folder, n), n.split("__", 1)[1]
        raise LoomError("File not found.", status=404)

    # ---- sending -----------------------------------------------------------------------------------------------
    def send(self, peer, text="", title="", reply_to=None, reaction=None, files=None, image=None, method=None, force=False,
             telemetry=False, commands=None, group=None, together=None, quiet=False):
        """Send a message. files: [{"name", "data_b64"}]; image: {"type": "jpg", "data_b64"}; reaction: {"to", "emoji"}.
        Returns the stored message. A peer whose key is not known yet gets a waiting message, sent when it is heard."""
        peer = str(peer or "").lower()
        if not HASH.match(peer):
            raise LoomError("Not a Reticulum address (32 hex digits).")
        if peer == self.address:
            raise LoomError("That is this node's own address.")
        text, title = str(text or ""), str(title or "")[:200]
        parts, total = [], len(text.encode())
        for f in (files or [])[:MAX_FILES]:
            try:
                data = base64.b64decode(f.get("data_b64") or "", validate=True)
            except (ValueError, AttributeError):
                raise LoomError("A file was not received completely.")
            if not data:
                raise LoomError("A file is empty.")
            parts.append(("file", safe_name(f.get("name")), data))
            total += len(data)
        if image:
            try:
                data = base64.b64decode(image.get("data_b64") or "", validate=True)
            except (ValueError, AttributeError):
                raise LoomError("The picture was not received completely.")
            kind = re.sub(r"[^a-z0-9]", "", str(image.get("type") or "jpg").lower())[:5] or "jpg"
            parts.append(("image", "picture." + kind, data))
            total += len(data)
        if reaction and not (isinstance(reaction, dict) and MSG_HASH.match(str(reaction.get("to", "")).lower()) and reaction.get("emoji")):
            raise LoomError("A reaction needs the message it reacts to and an emoji.")
        if not (text.strip() or parts or reaction or telemetry or commands):
            raise LoomError("Nothing to send.")
        if total > MAX_SEND:
            raise LoomError("A message can be up to %s; this one is %s." % (size_text(MAX_SEND), size_text(total)))
        if method not in (None, "direct", "opportunistic", "propagated"):
            raise LoomError("Unknown delivery method.")
        dest_hash = bytes.fromhex(peer)
        if self.store.blocked(peer):
            raise LoomError("This address is blocked. Unblock it to write to it.")
        bps = self.path_rate(dest_hash) if total > SLOW_MAX and not force else None
        if bps and bps < SLOW_BPS:
            raise LoomError("The way to this peer is a slow radio link (%s bit/s): %s would take it over for about %d minutes. Send anyway?"
                            % (_kbps(bps), size_text(total), max(1, total * 8 // bps // 60)), code="slow_link", status=409)
        quote = None
        if reply_to:
            reply_to = str(reply_to).lower()
            if not MSG_HASH.match(reply_to):
                raise LoomError("A reply needs the hash of the message it answers.")
            orig = self.store.message(reply_to)
            quote = (orig or {}).get("content", "")[:200] or None
        when = time.time()
        stored = []
        for i, (kind, name, data) in enumerate(parts):
            stored.append(self._put_file("o%s-%d" % (secrets.token_hex(7), i), name, data, kind))
        draft = {"peer": peer, "dir": "out", "t": when, "title": title, "content": text, "reply_to": reply_to, "reply_quote": quote,
                 "reaction_to": str((reaction or {}).get("to") or "").lower() or None, "reaction": str((reaction or {}).get("emoji") or "")[:16] or None,
                 "files": stored or None, "attempts": 0, "grp": (group or {}).get("id")}
        control = bool((telemetry or commands) and not text.strip() and not parts)
        extra = {k: v for k, v in (("method_wanted", method), ("telemetry", telemetry or None), ("commands", commands),
                                   ("together", together), ("control", control or None)) if v}
        if group:
            extra["group"] = {"name": group["name"], "members": group["members"]}
        draft["extra"] = extra or None
        if self.RNS.Identity.recall(dest_hash) is None:
            self.RNS.Transport.request_path(dest_hash)
            row = self.store.add_message(dict(draft, hash="w" + secrets.token_hex(15), state="waiting"))
            self.emit("message", row)
            return row
        return self._dispatch(draft)

    def _build(self, row):
        RNS, LXMF = self.RNS, self.LXMF
        dest_hash = bytes.fromhex(row["peer"])
        ident = RNS.Identity.recall(dest_hash)
        dest = RNS.Destination(ident, RNS.Destination.OUT, RNS.Destination.SINGLE, "lxmf", "delivery")
        fields = {}
        if row.get("reply_to"):
            fields[LXMF.FIELD_REPLY_TO] = bytes.fromhex(row["reply_to"])
            if row.get("reply_quote"):
                fields[LXMF.FIELD_REPLY_QUOTE] = row["reply_quote"].encode("utf-8")
        if row.get("reaction_to"):
            fields[LXMF.FIELD_REACTION] = {LXMF.REACTION_TO: bytes.fromhex(row["reaction_to"]), LXMF.REACTION_CONTENT: (row.get("reaction") or "").encode("utf-8")}
        atts = []
        for f in row.get("files") or []:
            path, name = self.file_path(f["id"])
            with open(path, "rb") as fh:
                data = fh.read()
            if f.get("kind") == "image":
                fields[LXMF.FIELD_IMAGE] = [name.rsplit(".", 1)[-1], data]
            else:
                atts.append([name, data])
        if atts:
            fields[LXMF.FIELD_FILE_ATTACHMENTS] = atts
        ex = row.get("extra") or {}
        packed = self._telemetry_for(row["peer"], row.get("grp"), ex)
        if packed:
            fields[LXMF.FIELD_TELEMETRY] = packed
        if ex.get("commands"):
            fields[LXMF.FIELD_COMMANDS] = [{int(k): v for k, v in c.items()} for c in ex["commands"]]
        if row.get("grp") and ex.get("group"):
            fields[LXMF.FIELD_GROUP] = {0: bytes.fromhex(row["grp"]), 1: ex["group"]["name"],
                                        2: [bytes.fromhex(m) for m in ex["group"]["members"]]}
        wanted = ex.get("method_wanted")
        if wanted == "propagated":
            m = LXMF.LXMessage.PROPAGATED
        elif wanted == "opportunistic":
            m = LXMF.LXMessage.OPPORTUNISTIC
        elif wanted == "direct":
            m = LXMF.LXMessage.DIRECT
        elif not self.router.delivery_link_available(dest_hash) and RNS.Identity.current_ratchet_id(dest_hash) is not None:
            m = LXMF.LXMessage.OPPORTUNISTIC        # no link open: one packet is quicker than setting one up
        else:
            m = LXMF.LXMessage.DIRECT
        if m == LXMF.LXMessage.PROPAGATED and self.router.get_outbound_propagation_node() is None:
            raise LoomError("Choose a propagation node first.")
        msg = LXMF.LXMessage(dest, self.dest, row.get("content") or "", row.get("title") or "", fields=fields or None, desired_method=m,
                             include_ticket=bool(self.settings["stamp_cost"]))   # people written to may answer without a stamp
        msg.timestamp = float(row["t"])              # a retry keeps the first timestamp, so it is the same message
        msg.try_propagation_on_fail = bool(self.settings["propagation_fallback"]) and m != LXMF.LXMessage.PROPAGATED
        msg.register_failed_callback(self._failed)
        return msg

    def outbound_queue(self):
        """LXMF's outbound queue as it stands, for finding why a message waits: each message's state, method, attempts,
        whether LXMF holds it behind another on a slow path, and the state of the link it would use."""
        LXMF, RNS, r = self.LXMF, self.RNS, self.router
        names = {getattr(LXMF.LXMessage, k): k.lower() for k in ("GENERATING", "OUTBOUND", "SENDING", "SENT", "DELIVERED", "REJECTED", "CANCELLED", "FAILED")}
        links = {RNS.Link.PENDING: "pending", RNS.Link.HANDSHAKE: "handshake", RNS.Link.ACTIVE: "active", RNS.Link.STALE: "stale", RNS.Link.CLOSED: "closed"}
        out = []
        for m in list(r.pending_outbound):
            d = m.get_destination().hash
            link = r.direct_links.get(d) or r.backchannel_links.get(d)
            try:
                held = bool(r.slow_path_held(m, d)) if m.method == LXMF.LXMessage.DIRECT else False
            except Exception:
                held = None
            out.append({"hash": m.hash.hex() if m.hash else None, "to": d.hex(), "state": names.get(m.state, m.state),
                        "method": _method(LXMF, m.method), "attempts": m.delivery_attempts, "max_attempts": r.attempt_limit(m),
                        "next_attempt_in_s": round(m.next_delivery_attempt - time.time(), 1) if hasattr(m, "next_delivery_attempt") else None,
                        "progress": round(float(m.progress or 0), 2), "held_behind_another": held, "slow_path": bool(r.slow_path(d)),
                        "link": links.get(link.status, link.status) if link else None,
                        "link_age_s": round(time.time() - link.activated_at, 1) if link and getattr(link, "activated_at", None) else None,
                        "link_last_inbound_s": round(time.time() - link.last_inbound, 1) if link and getattr(link, "last_inbound", 0) else None,
                        "resource": getattr(getattr(m, "resource_representation", None), "status", None)})
        return {"queue": out, "round_trip_s": {o["to"]: round(r.destination_round_trip(bytes.fromhex(o["to"])), 1) for o in out}}

    def _pn_version(self, pn):
        """The LXMF version a propagation node announces (its metadata carries it), as a tuple, or None."""
        try:
            import RNS.vendor.umsgpack as msgpack
            from LXMF.LXMF import PN_META_VERSION
            data = msgpack.unpackb(self.RNS.Identity.recall_app_data(pn))
            v = data[6].get(PN_META_VERSION)
            v = v.decode() if isinstance(v, (bytes, bytearray)) else str(v)
            return tuple(int(x) for x in v.split(".")[:3])
        except Exception:
            return None

    def _pn_needs_legacy(self):
        """The older kind of stamp for a node known to need it, or announcing an LXMF before 1.3: no refusal first."""
        pn = self.router.get_outbound_propagation_node()
        if pn is None:
            return False
        if pn.hex() in (self.settings["pn_legacy"] or []):
            return True
        v = self._pn_version(pn)
        return v is not None and v < (1, 3, 0)

    def _legacy_stamp(self, msg):
        """Gives a message for the propagation node the older kind of propagation stamp (LXMF before 1.3 takes only
        that kind, and throttles a sender after a refusal, so a node known to need it gets it at once)."""
        from LXMF import LXStamper
        msg.packed = None
        msg.pack()
        cost = self.router.get_outbound_propagation_cost()
        if cost is None:
            raise LoomError("the propagation node's stamp cost is not known")
        stamp, _ = LXStamper.generate_stamp(msg.transient_id, cost, expand_rounds=LXStamper.WORKBLOCK_EXPAND_ROUNDS_PN_LEGACY)
        if not stamp:
            raise LoomError("no stamp could be made")
        msg.propagation_stamp, msg.propagation_stamp_valid, msg.defer_propagation_stamp = stamp, True, False
        msg.packed = None
        msg.pack()
        msg.loom_legacy = True

    def _dispatch(self, row, old_hash=None):
        msg = self._build(row)
        if msg.desired_method == self.LXMF.LXMessage.PROPAGATED and self._pn_needs_legacy():
            self._legacy_stamp(msg)
        self.router.handle_outbound(msg)
        h = msg.hash.hex()
        with self.lock:
            self.inflight[h] = msg
        state = _state(self.LXMF, msg)
        if old_hash and old_hash != h:
            self.store._run("DELETE FROM messages WHERE hash=?", (old_hash,))
        existing = self.store.message(h)
        if existing:
            saved = self.store.set_message(h, state=state, attempts=(existing.get("attempts") or 0) + 1, last_try=time.time(), progress=0)
        else:
            saved = self.store.add_message(dict(row, hash=h, state=state, method=_method(self.LXMF, msg.desired_method), attempts=1, last_try=time.time()))
        self.seen_state[h] = (state, 0)
        self.emit("message", dict(saved, replaces=old_hash) if old_hash and old_hash != h else saved)
        return saved

    def resend(self, h):
        row = self.store.message(h)
        if not row or row["dir"] != "out":
            raise LoomError("Message not found.", status=404)
        if row["state"] not in ("failed", "waiting", "rejected", "cancelled"):
            raise LoomError("That message is not waiting to be sent again.")
        if self.RNS.Identity.recall(bytes.fromhex(row["peer"])) is None:
            self.RNS.Transport.request_path(bytes.fromhex(row["peer"]))
            return self.store.set_message(h, state="waiting")
        return self._dispatch(row, old_hash=h)

    def _resend_all(self, hashes):
        for h in hashes:
            try:
                self.resend(h)
            except Exception as e:
                self.emit("log", {"level": "info", "text": "resend of %s: %s" % (h[:8], e)})

    def _failed(self, msg):
        """LXMF gave up on a message. With a propagation node chosen, leave it there for the peer instead.

        LXMF calls this from inside its outbound processing, holding its processing lock, and handle_outbound waits
        for that lock: handing the message back on this thread would wait for ever and stop every message after it.
        So the hand-back runs on a thread of its own, once LXMF has let go."""
        try:
            # direct delivery failed: the way known to the peer may be stale (a router on it restarted, or the way
            # was learned before a change upstream). Forget it and ask again, so the next message finds a fresh one.
            dest = msg.get_destination().hash
            if self.RNS.Transport.expire_path(dest):
                self.RNS.Transport.request_path(dest)
        except Exception:
            pass
        if getattr(msg, "try_propagation_on_fail", False) and self.router.get_outbound_propagation_node() is not None:
            msg.try_propagation_on_fail = False
            msg.loom_falling_back = True                   # _watch must not report it failed meanwhile
            threading.Thread(target=self._fall_back, args=(msg,), daemon=True, name="loom-fallback").start()

    def _fall_back(self, msg):
        LXMF = self.LXMF
        lock = self.router.outbound_processing_lock
        t = time.time()
        while lock.locked() and time.time() - t < 120:
            time.sleep(0.05)
        try:
            msg.desired_method = LXMF.LXMessage.PROPAGATED
            msg.packed = None
            msg.delivery_attempts = 0
            if hasattr(msg, "next_delivery_attempt"):
                del msg.next_delivery_attempt
            if self._pn_needs_legacy():
                try:
                    self._legacy_stamp(msg)
                except Exception as e:
                    self.emit("log", {"level": "warning", "text": "older stamp: %s" % e})
            self.router.handle_outbound(msg)
        except Exception as e:
            self.emit("log", {"level": "warning", "text": "could not leave the message with the propagation node: %s" % e})
        finally:
            msg.loom_falling_back = False

    def _watch(self):
        """Follow messages on their way and report every change of state."""
        LXMF = self.LXMF
        while self.running:
            time.sleep(0.5)
            with self.lock:
                items = list(self.inflight.items())
            for h, msg in items:
                st = _state(LXMF, msg)
                if st == "failed" and (getattr(msg, "try_propagation_on_fail", False) or getattr(msg, "loom_falling_back", False)):
                    continue                               # the fallback is about to take it
                if st == "rejected" and msg.desired_method == LXMF.LXMessage.PROPAGATED and not getattr(msg, "loom_legacy", False):
                    msg.loom_legacy = True                 # once: the node may only take the older kind of stamp
                    self.pn_refusals = getattr(self, "pn_refusals", 0) + 1
                    pn = self.router.get_outbound_propagation_node()
                    if pn is not None and pn.hex() not in (self.settings["pn_legacy"] or []):
                        self.settings.update(pn_legacy=((self.settings["pn_legacy"] or []) + [pn.hex()])[-20:])
                    threading.Thread(target=self._legacy_retry, args=(h,), daemon=True).start()
                    continue
                prog = round(float(getattr(msg, "progress", 0) or 0), 2)
                if self.seen_state.get(h) != (st, prog):
                    self.seen_state[h] = (st, prog)
                    row = self.store.set_message(h, state=st, progress=prog, method=_method(LXMF, getattr(msg, "method", None) or msg.desired_method))
                    self.emit("state", {"hash": h, "peer": row["peer"] if row else None, "state": st, "progress": prog,
                                        "method": row["method"] if row else None})
                if st in TERMINAL:
                    with self.lock:
                        self.inflight.pop(h, None)
                    self.seen_state.pop(h, None)

    def _legacy_retry(self, h):
        """A propagation node refused the message's stamp. Nodes on LXMF before 1.3 take only the older kind of
        propagation stamp (LXMF 1.3 nodes take both, for now): send the same message again with one of those."""
        row = self.store.message(h)
        try:
            msg = self._build(dict(row, extra=dict(row.get("extra") or {}, method_wanted="propagated")))
            msg.try_propagation_on_fail = False
            self._legacy_stamp(msg)
            self.router.handle_outbound(msg)
            with self.lock:
                self.inflight[msg.hash.hex()] = msg
            self.emit("log", {"level": "info", "text": "The propagation node refused the new kind of stamp; sent again with the older kind."})
        except Exception as e:
            self.store.set_message(h, state="rejected")
            self.emit("state", {"hash": h, "peer": row["peer"] if row else None, "state": "rejected", "progress": 0, "method": "propagated"})
            self.emit("log", {"level": "warning", "text": "retry with an older stamp failed: %s" % e})

    # ---- propagation -------------------------------------------------------------------------------------------
    def propagation(self):
        now = self.router.get_outbound_propagation_node() if getattr(self, "router", None) else None
        st = getattr(self.router, "propagation_transfer_state", 0) if getattr(self, "router", None) else 0
        return {"node": now.hex() if now else None, "auto": bool(self.settings["propagation_auto"]),
                "fallback": bool(self.settings["propagation_fallback"]), "sync_every_min": self.settings["sync_every_min"],
                "heard": self.store.stores(), "state": st,
                "progress": float(getattr(self.router, "propagation_transfer_progress", 0) or 0) if getattr(self, "router", None) else 0,
                "last_result": getattr(self.router, "propagation_transfer_last_result", None) if getattr(self, "router", None) else None,
                "older_stamps": bool(now) and self._pn_needs_legacy(),     # the node takes only LXMF 1.2's kind
                "node_lxmf": ".".join(map(str, self._pn_version(now))) if now and self._pn_version(now) else None,
                "refused_since_start": getattr(self, "pn_refusals", 0)}

    def set_propagation(self, node=None, auto=None, fallback=None, sync_every_min=None):
        changes = {}
        if node is not None:
            node = str(node).lower()
            if node and not HASH.match(node):
                raise LoomError("Not a Reticulum address.")
            if node:
                self.router.set_outbound_propagation_node(bytes.fromhex(node))
            else:
                self.router.outbound_propagation_node = None
            changes["propagation_node"] = node
        if auto is not None:
            changes["propagation_auto"] = bool(auto)
        if fallback is not None:
            changes["propagation_fallback"] = bool(fallback)
        if sync_every_min is not None:
            changes["sync_every_min"] = max(0, min(int(sync_every_min), 24 * 60))
        if changes:
            self.settings.update(**changes)
        return self.propagation()

    def sync(self):
        if self.router.get_outbound_propagation_node() is None:
            raise LoomError("Choose a propagation node first.")
        self.router.request_messages_from_propagation_node(self.identity)
        return {"requested": True}

    def _auto_propagation(self):
        """With none chosen and automatic choice on: the nearest propagation node heard in the last day."""
        if not self.settings["propagation_auto"] or self.settings["propagation_node"]:
            return
        fresh = [s for s in self.store.stores() if s["last_t"] > time.time() - 86400 and s["hops"] is not None]
        if fresh:
            best = min(fresh, key=lambda s: (s["hops"], -s["last_t"]))
            self.router.set_outbound_propagation_node(bytes.fromhex(best["hash"]))
            self.emit("propagation", self.propagation())

    def _timers(self):
        time.sleep(3)
        try:
            self.announce()
        except Exception:
            pass
        last_ann, last_sync, n = time.time(), time.time(), 0
        while self.running:
            time.sleep(5)
            n += 1
            now = time.time()
            try:
                if n == 3:
                    self.announce()          # the first announce can go out before links are up
                every = int(self.settings["announce_every_min"] or 0) * 60
                if every and now - last_ann >= every:
                    self.announce()
                    last_ann = now
                self._auto_propagation()
                se = int(self.settings["sync_every_min"] or 0) * 60
                if se and now - last_sync >= se and self.router.get_outbound_propagation_node() is not None:
                    self.router.request_messages_from_propagation_node(self.identity)
                    last_sync = now
            except Exception as e:
                self.emit("log", {"level": "warning", "text": "timer: %s" % e})


def _ts(v):
    try:
        v = float(v)
        return v if 0 < v < 4102444800 else time.time()
    except (TypeError, ValueError):
        return time.time()


def _kbps(bps):
    return "%.1f k" % (bps / 1000) if bps >= 1000 else str(int(bps))


def _method(LXMF, m):
    return {LXMF.LXMessage.DIRECT: "direct", LXMF.LXMessage.OPPORTUNISTIC: "opportunistic",
            LXMF.LXMessage.PROPAGATED: "propagated", LXMF.LXMessage.PAPER: "paper"}.get(m)


def _state(LXMF, msg):
    s = msg.state
    M = LXMF.LXMessage
    if s in (M.GENERATING, M.OUTBOUND):
        return "queued"
    if s == M.SENDING:
        return "sending"
    if s == M.SENT:
        return "stored" if getattr(msg, "method", None) == M.PROPAGATED else "sent"
    if s == M.DELIVERED:
        return "delivered"
    if s == M.REJECTED:
        return "rejected"
    if s == M.CANCELLED:
        return "cancelled"
    if s == M.FAILED:
        return "failed"
    return "queued"
