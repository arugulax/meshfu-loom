"""Rooms: Reticulum Relay Chat (RRC), IRC-style chat rooms on a hub. Join rooms on any RRC hub heard on the network
(MeshChatX, Nomad Network and rrcd hubs speak the same protocol), and host a hub on this node.

The wire protocol (CBOR maps with integer keys, over a Reticulum link to the hub's "rrc.hub" destination) follows
the RRC client and hub in MeshChatX and LXMFy (0BSD), which this module was written from; see NOTICE.

A hub knows who is in which room and passes messages on; it keeps no history. This node keeps the history of the
rooms it is in."""
import json, os, re, secrets, sqlite3, threading, time

PLUGIN = {"requires": ["identity:use", "settings:read", "network:raw"], "id": "rooms", "title": "Rooms (Relay Chat)",
          "description": "Chat rooms on RRC hubs, shared with MeshChatX and Nomad Network users; host a hub here too.",
          "panel": "rooms.html", "needs": ["cbor2"]}

# ---- protocol ----------------------------------------------------------------------------------------------------
APP, ASPECT = "rrc", "hub"
V = 1
K_V, K_T, K_ID, K_TS, K_SRC, K_ROOM, K_BODY, K_NICK = 0, 1, 2, 3, 4, 5, 6, 7
T_HELLO, T_WELCOME, T_JOIN, T_JOINED, T_PART, T_PARTED = 1, 2, 10, 11, 12, 13
T_MSG, T_NOTICE, T_ACTION, T_PING, T_PONG, T_ERROR = 20, 21, 22, 30, 31, 40
B_HELLO_NAME, B_HELLO_VER, B_HELLO_CAPS = 0, 1, 2
B_WELCOME_HUB, B_WELCOME_VER, B_WELCOME_CAPS, B_WELCOME_LIMITS = 0, 1, 2, 3
L_NICK, L_ROOM, L_BODY, L_ROOMS, L_RATE = 0, 1, 2, 3, 4
CAP_ACTION = 1
LIMITS = {L_NICK: 32, L_ROOM: 64, L_BODY: 350, L_ROOMS: 32, L_RATE: 240}
MAX_PACKET = 1024
CLIENT_NAME, CLIENT_VER = "meshfu-loom", "1"
HELLO_TRIES, HELLO_EVERY = 4, 8.0
RECONNECT_AFTER = 30.0
LINK_WAIT = 60.0                     # a link to a hub not open by then is given up and tried again


def _cbor():
    import cbor2
    return cbor2


def envelope(t, src, room=None, body=None, nick=None):
    env = {K_V: V, K_T: t, K_ID: secrets.token_bytes(8), K_TS: int(time.time() * 1000), K_SRC: bytes(src)}
    if room is not None:
        env[K_ROOM] = room
    if body is not None:
        env[K_BODY] = body
    if nick:
        env[K_NICK] = nick
    return _cbor().dumps(env)


def decode(data):
    if not isinstance(data, (bytes, bytearray)) or len(data) > MAX_PACKET:
        return None
    try:
        env = _cbor().loads(bytes(data))
    except Exception:
        return None
    if not isinstance(env, dict) or not isinstance(env.get(K_T), int) or env.get(K_V, V) != V:
        return None
    src = env.get(K_SRC)
    if not isinstance(src, (bytes, bytearray)) or len(src) != 16:
        return None
    for k in (K_ROOM, K_NICK):
        if env.get(k) is not None and not isinstance(env[k], str):
            return None
    return env


def norm_room(room, limit=64):
    r = str(room or "").strip().lower().lstrip("#")
    if not r or len(r.encode()) > limit or any(ord(c) < 33 for c in r):
        raise ValueError("A room name is one word of up to %d bytes." % limit)
    return r


def norm_nick(nick, limit=32):
    n = " ".join(str(nick or "").split())
    n = n.encode()[:limit].decode("utf-8", "ignore").strip()
    return n or None


def hub_name(app_data):
    try:
        obj = _cbor().loads(app_data)
        name = obj.get("hub") if isinstance(obj, dict) else None
        return name.strip()[:60] if isinstance(name, str) and name.strip() else None
    except Exception:
        return None


# ---- history -----------------------------------------------------------------------------------------------------
class History:
    def __init__(self, path):
        self.db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.lock = threading.Lock()
        with self.lock:
            self.db.executescript("""
              CREATE TABLE IF NOT EXISTS lines (id INTEGER PRIMARY KEY, hub TEXT, room TEXT, t REAL, kind TEXT, src TEXT,
                nick TEXT, text TEXT, mine INTEGER DEFAULT 0);
              CREATE INDEX IF NOT EXISTS lines_room ON lines(hub, room, t);
              CREATE TABLE IF NOT EXISTS hubs (hash TEXT PRIMARY KEY, name TEXT, hops INTEGER, last_t REAL);""")

    def add(self, hub, room, kind, src, nick, text, mine=False):
        with self.lock:
            cur = self.db.execute("INSERT INTO lines (hub, room, t, kind, src, nick, text, mine) VALUES (?,?,?,?,?,?,?,?)",
                                  (hub, room, time.time(), kind, src, nick, text, int(mine)))
            row = self.db.execute("SELECT * FROM lines WHERE id=?", (cur.lastrowid,)).fetchone()
        return dict(row)

    def lines(self, hub, room, limit=200, after=0):
        with self.lock:
            rows = self.db.execute("SELECT * FROM lines WHERE hub=? AND room=? AND id>? ORDER BY id DESC LIMIT ?",
                                   (hub, room, int(after), min(int(limit), 1000))).fetchall()
        return [dict(r) for r in reversed(rows)]

    def heard_hub(self, h, name, hops):
        with self.lock:
            self.db.execute("INSERT INTO hubs (hash, name, hops, last_t) VALUES (?,?,?,?) ON CONFLICT(hash) DO UPDATE SET "
                            "name=COALESCE(excluded.name, name), hops=excluded.hops, last_t=excluded.last_t", (h, name, hops, time.time()))

    def hubs(self):
        with self.lock:
            return [dict(r) for r in self.db.execute("SELECT * FROM hubs ORDER BY last_t DESC LIMIT 200").fetchall()]


# ---- a hub on this node -------------------------------------------------------------------------------------------
class _Session:
    def __init__(self, send, peer=None):
        self.send, self.peer, self.nick, self.welcomed, self.rooms = send, peer, None, False, set()
        self.tokens, self.t = float(LIMITS[L_RATE]), time.monotonic()

    def take(self):
        now = time.monotonic()
        self.tokens = min(float(LIMITS[L_RATE]), self.tokens + (now - self.t) * LIMITS[L_RATE] / 60.0)
        self.t = now
        if self.tokens < 1:
            return False
        self.tokens -= 1
        return True


class Hub:
    """Rooms come into being when someone joins and go when the last one leaves."""
    def __init__(self, plugin, name, greeting):
        RNS = plugin.RNS
        self.p, self.RNS, self.name, self.greeting = plugin, RNS, name, greeting
        self.ident = plugin.engine.identity
        self.dest = RNS.Destination(self.ident, RNS.Destination.IN, RNS.Destination.SINGLE, APP, ASPECT)
        self.dest.set_link_established_callback(self._linked)
        self.sessions, self.members, self.lock = {}, {}, threading.RLock()

    @property
    def address(self):
        return self.dest.hash.hex()

    def announce(self):
        self.dest.announce(app_data=_cbor().dumps({"proto": "rrc", "v": 1, "hub": self.name}))

    def _linked(self, link):
        with self.lock:
            if len(self.sessions) >= 512:
                link.teardown()
                return
            self.sessions[link] = _Session(lambda payload, l=link: self._send_link(l, payload))
        link.set_packet_callback(lambda data, pkt, l=link: self.packet(l, data))
        link.set_link_closed_callback(self._closed)

    def _send_link(self, link, payload):
        try:
            if link.status == self.RNS.Link.ACTIVE:
                self.RNS.Packet(link, payload).send()
        except Exception:
            pass

    def local(self, send, peer):
        """This node's own user, in the same process."""
        key = ("local", peer)
        with self.lock:
            self.sessions[key] = _Session(send, peer)
        return key

    def _closed(self, link):
        self.leave_all(link)

    def leave_all(self, key):
        with self.lock:
            s = self.sessions.pop(key, None)
            out = []
            if s:
                for r in list(s.rooms):
                    out += self._leave(key, s, r, ack=False)
        self._flush(out)

    def _err(self, key, text, room=None):
        return [(key, envelope(T_ERROR, self.ident.hash, room=room, body=text))]

    def packet(self, key, data):
        env = decode(data)
        if env is None:
            return
        with self.lock:
            s = self.sessions.get(key)
            if s is None:
                return
            if s.peer is None:
                ri = key.get_remote_identity() if hasattr(key, "get_remote_identity") else None
                if ri is None:
                    return                              # a hub talks only to identified peers
                s.peer = ri.hash
            out = self._route(key, s, env)
        self._flush(out)

    def _flush(self, out):
        for key, payload in out:
            s = self.sessions.get(key)
            if s:
                s.send(payload)

    def _route(self, key, s, env):
        t = env[K_T]
        if t == T_PING:
            return [(key, envelope(T_PONG, self.ident.hash, body=env.get(K_BODY)))]
        if t == T_PONG:
            return []
        if not s.take():
            return self._err(key, "rate limited", env.get(K_ROOM))
        if t == T_HELLO:
            s.nick = norm_nick(env.get(K_NICK)) or s.nick
            s.welcomed = True
            body = {B_WELCOME_HUB: self.name, B_WELCOME_VER: CLIENT_VER, B_WELCOME_CAPS: {CAP_ACTION: True},
                    B_WELCOME_LIMITS: dict(LIMITS)}
            out = [(key, envelope(T_WELCOME, self.ident.hash, body=body))]
            if self.greeting:
                out.append((key, envelope(T_NOTICE, self.ident.hash, body=self.greeting)))
            return out
        if not s.welcomed:
            return []
        try:
            room = norm_room(env.get(K_ROOM), LIMITS[L_ROOM]) if env.get(K_ROOM) is not None else None
        except ValueError as e:
            return self._err(key, str(e))
        if t == T_JOIN:
            if room is None:
                return self._err(key, "JOIN requires room name")
            if room not in s.rooms and len(s.rooms) >= LIMITS[L_ROOMS]:
                return self._err(key, "too many rooms", room)
            members = self.members.setdefault(room, set())
            out = []
            if key not in members:
                for m in members:
                    out.append((m, envelope(T_JOINED, self.ident.hash, room=room, body=[s.peer], nick=s.nick)))
            members.add(key)
            s.rooms.add(room)
            hashes = [self.sessions[m].peer for m in members if m in self.sessions and self.sessions[m].peer]
            out.append((key, envelope(T_JOINED, self.ident.hash, room=room, body=hashes)))
            return out
        if t == T_PART:
            if room is None or room not in s.rooms:
                return self._err(key, "not in room", room)
            return self._leave(key, s, room, ack=True)
        if t in (T_MSG, T_NOTICE, T_ACTION):
            body = env.get(K_BODY)
            if isinstance(body, str) and body.strip().startswith("/"):
                return self._err(key, "unrecognized command", room)
            if room is None:
                return self._err(key, "message requires room name")
            if not isinstance(body, str) or len(body.encode()) > LIMITS[L_BODY]:
                return self._err(key, "message too large", room)
            members = self.members.get(room)
            if not members:
                return self._err(key, "no such room", room)
            if key not in members:
                return self._err(key, "not in room", room)
            env[K_SRC], env[K_ROOM] = bytes(s.peer), room      # the sender is who the link says, not what it claims
            nick = norm_nick(env.get(K_NICK))
            if nick:
                s.nick = nick
            if s.nick:
                env[K_NICK] = s.nick
            else:
                env.pop(K_NICK, None)
            payload = _cbor().dumps(env)
            return [(m, payload) for m in members]
        return []

    def _leave(self, key, s, room, ack):
        s.rooms.discard(room)
        members = self.members.get(room, set())
        members.discard(key)
        out = [(m, envelope(T_PARTED, self.ident.hash, room=room, body=[s.peer], nick=s.nick)) for m in members]
        if not members:
            self.members.pop(room, None)
        if ack:
            out.append((key, envelope(T_PARTED, self.ident.hash, room=room, body=[s.peer])))
        return out

    def info(self):
        with self.lock:
            return {"address": self.address, "name": self.name, "people": len([s for s in self.sessions.values() if s.welcomed]),
                    "rooms": {r: len(m) for r, m in self.members.items()}}

    def stop(self):
        with self.lock:
            for key in list(self.sessions):
                if hasattr(key, "teardown"):
                    try:
                        key.teardown()
                    except Exception:
                        pass
            self.sessions.clear()
            self.members.clear()
        try:
            self.RNS.Transport.deregister_destination(self.dest)
        except Exception:
            pass


# ---- this node's connection to one hub ----------------------------------------------------------------------------
class Connection:
    def __init__(self, plugin, hub_hex, rooms):
        self.p, self.RNS, self.hub = plugin, plugin.RNS, hub_hex
        self.rooms = set(rooms)                     # rooms wanted (joined again after a reconnect)
        self.joined, self.members, self.nicks = set(), {}, {}
        self.status, self.text, self.hub_name = "disconnected", "", None
        self.link, self.local, self.welcomed, self.closing = None, None, False, False
        self.lock = threading.RLock()

    @property
    def me(self):
        return self.p.engine.identity.hash

    def nick(self):
        return norm_nick(self.p.cfg.get("nick") or self.p.settings["name"]) or None

    def connect(self):
        if self.closing:
            return
        hub = self.p.hub
        if hub and hub.address == self.hub:                 # our own hub: in process
            self.local = hub.local(lambda payload: self.packet(payload), self.me)
            self.status = "connecting"
            self._send(T_HELLO, body={B_HELLO_NAME: CLIENT_NAME, B_HELLO_VER: CLIENT_VER, B_HELLO_CAPS: {CAP_ACTION: True}})
            return
        RNS = self.RNS
        dh = bytes.fromhex(self.hub)
        ident = RNS.Identity.recall(dh)
        if ident is None:
            RNS.Transport.request_path(dh)
            self._set("waiting", "waiting to hear the hub")
            return
        if self.link is not None and self.link.status != RNS.Link.CLOSED:
            return                                          # one link to a hub at a time: one is open or opening
        dest = RNS.Destination(ident, RNS.Destination.OUT, RNS.Destination.SINGLE, APP, ASPECT)
        self._set("connecting", "opening a link")
        link = RNS.Link(dest)
        self.link = link                                    # current before any callback can fire
        link.set_link_established_callback(self._established)
        link.set_link_closed_callback(self._closed)
        link.set_packet_callback(lambda data, pkt, l=link: self.packet(data) if l is self.link else None)
        if link.status == RNS.Link.CLOSED:                  # failed at once (no way to the hub): try again later
            self._closed(link)
            return

        def watchdog():                                     # a link that never opens is given up and tried again
            if link is self.link and link.status not in (RNS.Link.ACTIVE, RNS.Link.CLOSED) and not self.closing:
                link.teardown()
                if link is self.link:
                    self._closed(link)
        threading.Timer(LINK_WAIT, watchdog).start()

    def _set(self, status, text=""):
        self.status, self.text = status, text
        self.p.loom.emit("hub", self.view())

    def _established(self, link):
        if link is not self.link:                           # an older link that opened late: not ours any more
            link.teardown()
            return
        link.identify(self.p.engine.identity)
        self._set("connecting", "saying hello")

        def hello():
            for _ in range(HELLO_TRIES):
                if link is not self.link or self.welcomed or link.status != self.RNS.Link.ACTIVE:
                    return
                self._send(T_HELLO, body={B_HELLO_NAME: CLIENT_NAME, B_HELLO_VER: CLIENT_VER, B_HELLO_CAPS: {CAP_ACTION: True}})
                time.sleep(HELLO_EVERY)
            if not self.welcomed and link is self.link:
                self._set("failed", "the hub did not answer")
                link.teardown()
        threading.Thread(target=hello, daemon=True).start()

    def _closed(self, link):
        if link is not self.link:                           # a stale link closing changes nothing
            return
        self.welcomed, self.link = False, None
        self.joined.clear()
        if not self.closing:
            self._set("disconnected", "link closed; trying again")
            threading.Timer(RECONNECT_AFTER, self.connect).start()

    def _send(self, t, room=None, body=None):
        payload = envelope(t, self.me, room=room, body=body, nick=self.nick())
        if self.local:
            self.p.hub.packet(self.local, payload)
            return True
        if self.link and self.link.status == self.RNS.Link.ACTIVE:
            self.RNS.Packet(self.link, payload).send()
            return True
        return False

    def packet(self, data):
        env = decode(data)
        if env is None:
            return
        t, room, body = env[K_T], env.get(K_ROOM), env.get(K_BODY)
        src = bytes(env[K_SRC]).hex()
        if t == T_PING:
            self._send(T_PONG, body=body)
        elif t == T_WELCOME:
            self.welcomed = True
            if isinstance(body, dict) and isinstance(body.get(B_WELCOME_HUB), str):
                self.hub_name = body[B_WELCOME_HUB][:60]
            self._set("connected")
            for r in sorted(self.rooms):
                self._send(T_JOIN, room=r)
        elif t == T_JOINED and room:
            hashes = [bytes(h).hex() for h in body or [] if isinstance(h, (bytes, bytearray))]
            mem = self.members.setdefault(room, set())
            if room not in self.joined:                     # our own join: the list of who is there
                self.joined.add(room)
                mem.update(hashes)
                self._line(room, "joined", self.me.hex(), self.nick(), "you joined")
            else:
                for h in hashes:
                    mem.add(h)
                    if env.get(K_NICK):
                        self.nicks[h] = env[K_NICK]
                    self._line(room, "joined", h, env.get(K_NICK), "joined")
        elif t == T_PARTED and room:
            hashes = [bytes(h).hex() for h in body or [] if isinstance(h, (bytes, bytearray))]
            if self.me.hex() in hashes:                     # the hub confirms that we left
                self.joined.discard(room)
                self.members.pop(room, None)
            else:
                for h in hashes:
                    self.members.get(room, set()).discard(h)
                    self._line(room, "parted", h, env.get(K_NICK) or self.nicks.get(h), "left")
        elif t in (T_MSG, T_NOTICE, T_ACTION) and isinstance(body, str):
            kind = {T_MSG: "msg", T_NOTICE: "notice", T_ACTION: "action"}[t]
            if env.get(K_NICK):
                self.nicks[src] = env[K_NICK]
            self._line(room or "", kind, src, env.get(K_NICK) or self.nicks.get(src), body[:2000], mine=src == self.me.hex())
        elif t == T_ERROR:
            self._line(room or "", "error", None, None, str(body or "error")[:300])

    def _line(self, room, kind, src, nick, text, mine=False):
        row = self.p.history.add(self.hub, room, kind, src, nick, text, mine)
        self.p.loom.emit("line", row)

    def join(self, room):
        self.rooms.add(room)
        if self.welcomed:
            self._send(T_JOIN, room=room)

    def part(self, room):
        self.rooms.discard(room)
        if self.welcomed and room in self.joined:
            self._send(T_PART, room=room)
        self.joined.discard(room)

    def say(self, room, text, action=False):
        if room not in self.joined:
            raise self.p.engine.Error("Not in that room (yet).")
        if len(text.encode()) > LIMITS[L_BODY]:
            raise self.p.engine.Error("A line can be up to %d bytes." % LIMITS[L_BODY])
        if not self._send(T_ACTION if action else T_MSG, room=room, body=text):
            raise self.p.engine.Error("Not connected to that hub.")

    def close(self):
        self.closing = True
        if self.local:
            self.p.hub.leave_all(self.local)
            self.local = None
        if self.link:
            try:
                self.link.teardown()
            except Exception:
                pass

    def view(self):
        return {"hub": self.hub, "name": self.hub_name, "status": self.status, "text": self.text, "rooms": sorted(self.rooms),
                "joined": sorted(self.joined), "members": {r: sorted(m) for r, m in self.members.items()},
                "nicks": dict(self.nicks)}


# ---- the plugin ---------------------------------------------------------------------------------------------------
DEFAULTS = {"nick": "", "joined": {}, "host": False, "hub_name": "", "greeting": "", "announce_every_min": 30}


class Rooms:
    aspect_filter = "rrc.hub"

    def __init__(self, loom):
        self.loom, self.RNS, self.engine, self.settings = loom, loom.RNS, loom.engine, loom.settings
        _cbor()                                                    # fails here, with a clear message, if missing
        self.path = os.path.join(loom.data_dir, "settings.json")
        self.cfg = dict(DEFAULTS)
        if os.path.isfile(self.path):
            with open(self.path, encoding="utf-8") as fh:
                self.cfg.update({k: v for k, v in json.load(fh).items() if k in DEFAULTS})
        self.history = History(os.path.join(loom.data_dir, "history.db"))
        self.hub, self.conns, self.running = None, {}, True
        if self.cfg["host"]:
            self._start_hub()
        self.RNS.Transport.register_announce_handler(self)
        for h, rooms in self.cfg["joined"].items():
            self._conn(h, rooms).connect()
        r = loom.router
        for path, fn, methods in (("/status", self.status, ["GET"]), ("/hubs", self.hubs, ["GET"]), ("/join", self.join, ["POST"]),
                                  ("/part", self.part, ["POST"]), ("/say", self.say, ["POST"]), ("/lines", self.lines, ["GET"]),
                                  ("/settings", self.set, ["PUT"])):
            r.add_api_route(path, fn, methods=methods)
        threading.Thread(target=self._timer, daemon=True, name="loom-rooms").start()

    def _save(self):
        tmp = self.path + ".new"
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(self.cfg, fh, indent=1)
        os.replace(tmp, self.path)

    def _start_hub(self):
        name = self.cfg["hub_name"] or ((self.settings["name"] + " rooms") if self.settings["name"] else "Loom rooms")
        self.hub = Hub(self, name, self.cfg["greeting"])
        self.hub.announce()
        self.history.heard_hub(self.hub.address, name, 0)

    def received_announce(self, destination_hash, announced_identity, app_data):
        h = destination_hash.hex()
        hops = self.RNS.Transport.hops_to(destination_hash)
        self.history.heard_hub(h, hub_name(app_data) if app_data else None, hops if hops < 128 else None)
        c = self.conns.get(h)
        if c and c.status in ("waiting", "disconnected", "failed"):
            c.connect()

    def _conn(self, h, rooms=()):
        c = self.conns.get(h)
        if not c:
            c = self.conns[h] = Connection(self, h, rooms)
        return c

    def _hub_arg(self, h):
        h = str(h or "").strip().lower()
        if not re.match(r"^[0-9a-f]{32}$", h):
            raise self.engine.Error("A hub address is 32 hex digits.")
        return h

    def _room_arg(self, room):
        try:
            return norm_room(room)
        except ValueError as e:
            raise self.engine.Error(str(e))

    # ---- API
    def status(self):
        return {"settings": {k: v for k, v in self.cfg.items() if k != "joined"}, "hub": self.hub.info() if self.hub else None,
                "connections": [c.view() for c in self.conns.values()], "me": self.engine.identity.hash.hex()}

    def hubs(self):
        return {"hubs": self.history.hubs()}

    def join(self, body: dict):
        h, room = self._hub_arg(body.get("hub")), self._room_arg(body.get("room"))
        c = self._conn(h)
        c.join(room)
        self.cfg["joined"] = dict(self.cfg["joined"], **{h: sorted(c.rooms)})
        self._save()
        if c.status in ("disconnected", "failed", "waiting") and not c.link and not c.local:
            c.connect()
        return c.view()

    def part(self, body: dict):
        h, room = self._hub_arg(body.get("hub")), self._room_arg(body.get("room"))
        c = self.conns.get(h)
        if not c:
            raise self.engine.Error("Not connected to that hub.", status=404)
        c.part(room)
        joined = dict(self.cfg["joined"])
        if c.rooms:
            joined[h] = sorted(c.rooms)
        else:
            joined.pop(h, None)
            c.close()
            self.conns.pop(h, None)
        self.cfg["joined"] = joined
        self._save()
        return {"ok": True}

    def say(self, body: dict):
        h, room = self._hub_arg(body.get("hub")), self._room_arg(body.get("room"))
        text = str(body.get("text") or "").strip()
        if not text:
            raise self.engine.Error("Nothing to say.")
        c = self.conns.get(h)
        if not c:
            raise self.engine.Error("Not connected to that hub.", status=404)
        c.say(room, text, bool(body.get("action")))
        return {"ok": True}

    def lines(self, hub: str, room: str, after: int = 0, limit: int = 200):
        return {"lines": self.history.lines(self._hub_arg(hub), self._room_arg(room), limit, after)}

    def set(self, body: dict):
        bad = set(body) - {"nick", "host", "hub_name", "greeting", "announce_every_min"}
        if bad:
            raise self.engine.Error("Unknown settings: %s." % ", ".join(sorted(bad)))
        c = dict(self.cfg)
        for k, n in (("nick", 32), ("hub_name", 40), ("greeting", 300)):
            if k in body:
                v = " ".join(str(body[k] or "").split())[:n]
                if any(ord(ch) < 32 for ch in v):
                    raise self.engine.Error("%s has characters that cannot be used." % k)
                c[k] = v
        if "announce_every_min" in body:
            c["announce_every_min"] = max(0, min(int(body["announce_every_min"]), 24 * 60))
        if "host" in body:
            c["host"] = bool(body["host"])
        was_host, was_name = bool(self.cfg["host"]), (self.cfg["hub_name"], self.cfg["greeting"])
        self.cfg = c
        self._save()
        if was_host and (not c["host"] or (c["hub_name"], c["greeting"]) != was_name):
            mine = self.hub.address
            if mine in self.conns:
                self.conns[mine].close()
                self.conns.pop(mine)
            self.hub.stop()
            self.hub = None
        if c["host"] and not self.hub:
            self._start_hub()
            mine = self.hub.address
            if mine in c["joined"]:
                self._conn(mine, c["joined"][mine]).connect()
        return self.status()

    def _timer(self):
        last = time.time()
        while self.running:
            time.sleep(15)
            every = int(self.cfg["announce_every_min"])
            if self.hub and every and time.time() - last > every * 60:
                last = time.time()
                try:
                    self.hub.announce()
                except Exception:
                    pass

    def stop(self):
        self.running = False
        for c in self.conns.values():
            c.close()
        if self.hub:
            self.hub.stop()


def setup(loom):
    return Rooms(loom)
