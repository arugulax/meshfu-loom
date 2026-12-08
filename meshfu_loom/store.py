"""What Loom remembers: peers heard, messages sent and received (with their delivery states), propagation nodes heard.

One SQLite file, used from Reticulum's threads and the API alike, behind one lock."""
import json, sqlite3, threading, time

SCHEMA = """
CREATE TABLE IF NOT EXISTS peers (
  hash TEXT PRIMARY KEY, name TEXT, hops INTEGER, via TEXT, first_t REAL, last_t REAL, announces INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS messages (
  hash TEXT PRIMARY KEY, peer TEXT NOT NULL, dir TEXT NOT NULL, t REAL NOT NULL, title TEXT, content TEXT,
  state TEXT, method TEXT, progress REAL DEFAULT 0, attempts INTEGER DEFAULT 0, last_try REAL,
  reply_to TEXT, reply_quote TEXT, reaction_to TEXT, reaction TEXT, files TEXT, extra TEXT, read INTEGER DEFAULT 0);
CREATE INDEX IF NOT EXISTS messages_peer ON messages(peer, t);
CREATE INDEX IF NOT EXISTS messages_state ON messages(state);
CREATE TABLE IF NOT EXISTS stores (
  hash TEXT PRIMARY KEY, name TEXT, hops INTEGER, via TEXT, last_t REAL);
CREATE TABLE IF NOT EXISTS blocked (
  address TEXT PRIMARY KEY, identity TEXT, name TEXT, reason TEXT, t REAL);
CREATE TABLE IF NOT EXISTS positions (
  address TEXT PRIMARY KEY, lat REAL, lon REAL, alt REAL, speed REAL, bearing REAL, accuracy REAL, t REAL,
  battery REAL, charging INTEGER, via TEXT, received_t REAL);
CREATE TABLE IF NOT EXISTS track (address TEXT, lat REAL, lon REAL, t REAL);
CREATE INDEX IF NOT EXISTS track_address ON track(address, t);
CREATE TABLE IF NOT EXISTS groups (id TEXT PRIMARY KEY, name TEXT, members TEXT, created_t REAL, origin TEXT);
"""
# columns added after the first release: (table, column, definition)
ADDED = (("peers", "favorite", "INTEGER DEFAULT 0"), ("peers", "identity", "TEXT"), ("peers", "source", "TEXT"),
         ("messages", "grp", "TEXT"), ("peers", "loc_share", "INTEGER"), ("groups", "loc_share", "INTEGER"))
VISIBLE = "(extra IS NULL OR extra NOT LIKE '%\"control\": true%')"     # requests and answers carrying only telemetry
TRACK_KEEP = 500                        # points kept per person for trails
MSG_COLS = ("hash", "peer", "dir", "t", "title", "content", "state", "method", "progress", "attempts", "last_try",
            "reply_to", "reply_quote", "reaction_to", "reaction", "files", "extra", "read", "grp")


class Store:
    def __init__(self, path):
        self.db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.lock = threading.RLock()
        with self.lock:
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.executescript(SCHEMA)
            for table, col, definition in ADDED:
                have = [r[1] for r in self.db.execute("PRAGMA table_info(%s)" % table)]
                if col not in have:
                    self.db.execute("ALTER TABLE %s ADD COLUMN %s %s" % (table, col, definition))

    def _all(self, sql, args=()):
        with self.lock:
            return [dict(r) for r in self.db.execute(sql, args).fetchall()]

    def _one(self, sql, args=()):
        rows = self._all(sql, args)
        return rows[0] if rows else None

    def _run(self, sql, args=()):
        with self.lock:
            return self.db.execute(sql, args)

    # ---- peers
    def heard_peer(self, h, name, hops, via, identity=None, announced=True):
        now = time.time()
        with self.lock:
            old = self._one("SELECT name FROM peers WHERE hash=?", (h,))
            if old:
                self._run("UPDATE peers SET name=COALESCE(?, name), hops=COALESCE(?, hops), via=COALESCE(?, via), "
                          "identity=COALESCE(?, identity), last_t=CASE WHEN ? THEN ? ELSE last_t END, "
                          "announces=announces+? WHERE hash=?",
                          (name, hops, via, identity, int(announced), now, int(announced), h))
            else:
                self._run("INSERT INTO peers (hash, name, hops, via, identity, first_t, last_t, announces, source) "
                          "VALUES (?,?,?,?,?,?,?,?,?)",
                          (h, name, hops, via, identity, now, now if announced else None, int(announced),
                           "announce" if announced else "added"))
        return self.peer(h)

    def add_contact(self, h, name, identity):
        """A peer added by hand (from a QR card or an address), before it was heard."""
        with self.lock:
            if self.peer(h):
                self._run("UPDATE peers SET name=COALESCE(?, name), identity=COALESCE(?, identity), favorite=1 WHERE hash=?",
                          (name, identity, h))
            else:
                self._run("INSERT INTO peers (hash, name, identity, first_t, announces, favorite, source) VALUES (?,?,?,?,0,1,'added')",
                          (h, name, identity, time.time()))
        return self.peer(h)

    def set_favorite(self, h, on):
        self._run("UPDATE peers SET favorite=? WHERE hash=?", (1 if on else 0, h))
        return self.peer(h)

    def set_loc_share(self, h, bits):
        """None: as the default says; 0: never; else Meshtastic's precision bits."""
        self._run("UPDATE peers SET loc_share=? WHERE hash=?", (bits, h))
        return self.peer(h)

    def set_group_loc_share(self, gid, bits):
        self._run("UPDATE groups SET loc_share=? WHERE id=?", (bits, gid))
        return self.group(gid)

    def forget_peer(self, h):
        self._run("DELETE FROM peers WHERE hash=?", (h,))

    def peer(self, h):
        return self._one("SELECT * FROM peers WHERE hash=?", (h,))

    def peers(self, q=None, favorites=False, limit=500):
        sql, args = "SELECT * FROM peers WHERE hash NOT IN (SELECT address FROM blocked)", []
        if q:
            like = "%" + q.replace("%", "") + "%"
            sql += " AND (name LIKE ? OR hash LIKE ?)"
            args += [like, like]
        if favorites:
            sql += " AND favorite=1"
        sql += " ORDER BY favorite DESC, COALESCE(last_t, first_t) DESC LIMIT ?"
        return self._all(sql, tuple(args) + (min(int(limit), 2000),))

    # ---- blocked people
    def block(self, address, identity, name, reason):
        self._run("INSERT INTO blocked (address, identity, name, reason, t) VALUES (?,?,?,?,?) ON CONFLICT(address) DO UPDATE SET "
                  "identity=COALESCE(excluded.identity, identity), name=COALESCE(excluded.name, name), reason=excluded.reason",
                  (address, identity, name, reason, time.time()))

    def unblock(self, address):
        row = self._one("SELECT * FROM blocked WHERE address=?", (address,))
        self._run("DELETE FROM blocked WHERE address=?", (address,))
        return row

    def blocked(self, address=None):
        if address:
            return self._one("SELECT * FROM blocked WHERE address=?", (address,))
        return self._all("SELECT * FROM blocked ORDER BY t DESC")

    def blocked_identity(self, identity):
        return self._one("SELECT * FROM blocked WHERE identity=?", (identity,))

    # ---- propagation nodes heard
    def heard_store(self, h, name, hops, via):
        self._run("INSERT INTO stores (hash, name, hops, via, last_t) VALUES (?,?,?,?,?) ON CONFLICT(hash) DO UPDATE SET "
                  "name=COALESCE(excluded.name, name), hops=excluded.hops, via=excluded.via, last_t=excluded.last_t",
                  (h, name, hops, via, time.time()))

    def stores(self):
        return self._all("SELECT * FROM stores ORDER BY last_t DESC LIMIT 200")

    # ---- messages
    @staticmethod
    def _out(row):
        if row is None:
            return None
        for k in ("files", "extra"):
            row[k] = json.loads(row[k]) if row.get(k) else None
        return row

    def add_message(self, m):
        m = dict(m)
        for k in ("files", "extra"):
            if m.get(k) is not None and not isinstance(m[k], str):
                m[k] = json.dumps(m[k])
        cols = [c for c in MSG_COLS if c in m]
        self._run("INSERT OR IGNORE INTO messages (%s) VALUES (%s)" % (",".join(cols), ",".join("?" * len(cols))), tuple(m[c] for c in cols))
        return self.message(m["hash"])

    def set_message(self, h, **changes):
        cols = [c for c in changes if c in MSG_COLS and c != "hash"]
        if cols:
            self._run("UPDATE messages SET %s WHERE hash=?" % ",".join("%s=?" % c for c in cols), tuple(changes[c] for c in cols) + (h,))
        return self.message(h)

    def message(self, h):
        return self._out(self._one("SELECT * FROM messages WHERE hash=?", (h,)))

    def messages(self, peer=None, before=None, limit=100):
        sql, args = "SELECT * FROM messages WHERE " + VISIBLE, []
        if peer:
            sql += " AND peer=? AND grp IS NULL"
            args.append(peer)
        if before:
            sql += " AND t<?"
            args.append(float(before))
        sql += " ORDER BY t DESC LIMIT ?"
        args.append(min(int(limit), 500))
        return [self._out(r) for r in reversed(self._all(sql, tuple(args)))]

    def conversations(self):
        return self._all("""SELECT m.peer, MAX(m.t) AS last_t, COUNT(*) AS count,
                              SUM(CASE WHEN m.dir='in' AND m.read=0 AND m.reaction_to IS NULL THEN 1 ELSE 0 END) AS unread,
                              p.name, p.hops, p.via, p.last_t AS heard_t
                            FROM messages m LEFT JOIN peers p ON p.hash=m.peer WHERE m.grp IS NULL AND """ + VISIBLE.replace("extra", "m.extra") +
                         """ GROUP BY m.peer ORDER BY last_t DESC""")

    def group_messages(self, gid, limit=200):
        rows = self._all("SELECT * FROM messages WHERE grp=? AND " + VISIBLE + " ORDER BY t DESC LIMIT ?", (gid, min(int(limit), 1000)))
        return [self._out(r) for r in reversed(rows)]

    # ---- positions
    def set_position(self, address, loc, battery=None, via=None):
        now = time.time()
        with self.lock:
            self._run("INSERT INTO positions (address, lat, lon, alt, speed, bearing, accuracy, t, battery, charging, via, received_t) "
                      "VALUES (?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(address) DO UPDATE SET lat=excluded.lat, lon=excluded.lon, "
                      "alt=excluded.alt, speed=excluded.speed, bearing=excluded.bearing, accuracy=excluded.accuracy, t=excluded.t, "
                      "battery=COALESCE(excluded.battery, battery), charging=COALESCE(excluded.charging, charging), via=excluded.via, "
                      "received_t=excluded.received_t",
                      (address, loc["lat"], loc["lon"], loc.get("alt"), loc.get("speed"), loc.get("bearing"), loc.get("accuracy"),
                       loc.get("t") or now, (battery or {}).get("percent"), None if battery is None else int(bool(battery.get("charging"))),
                       via, now))
            self._run("INSERT INTO track (address, lat, lon, t) VALUES (?,?,?,?)", (address, loc["lat"], loc["lon"], loc.get("t") or now))
            self._run("DELETE FROM track WHERE address=? AND t < (SELECT t FROM track WHERE address=? ORDER BY t DESC LIMIT 1 OFFSET ?)",
                      (address, address, TRACK_KEEP - 1))
        return self._one("SELECT * FROM positions WHERE address=?", (address,))

    def positions(self):
        return self._all("SELECT p.*, pe.name FROM positions p LEFT JOIN peers pe ON pe.hash=p.address "
                         "WHERE p.address NOT IN (SELECT address FROM blocked) ORDER BY p.received_t DESC")

    def track(self, address, limit=TRACK_KEEP):
        return self._all("SELECT lat, lon, t FROM track WHERE address=? ORDER BY t", (address,))[-limit:]

    # ---- groups
    def save_group(self, gid, name, members, origin):
        self._run("INSERT INTO groups (id, name, members, created_t, origin) VALUES (?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET "
                  "name=excluded.name, members=excluded.members", (gid, name, json.dumps(sorted(set(members))), time.time(), origin))
        return self.group(gid)

    def group(self, gid):
        g = self._one("SELECT * FROM groups WHERE id=?", (gid,))
        if g:
            g["members"] = json.loads(g["members"] or "[]")
        return g

    def groups(self):
        out = []
        for g in self._all("SELECT * FROM groups ORDER BY created_t DESC"):
            g["members"] = json.loads(g["members"] or "[]")
            last = self._one("SELECT MAX(t) AS t, SUM(CASE WHEN dir='in' AND read=0 THEN 1 ELSE 0 END) AS unread FROM messages WHERE grp=?", (g["id"],))
            g["last_t"], g["unread"] = last["t"], last["unread"] or 0
            out.append(g)
        return out

    def delete_group(self, gid):
        self._run("DELETE FROM groups WHERE id=?", (gid,))

    def mark_read(self, peer):
        self._run("UPDATE messages SET read=1 WHERE peer=? AND dir='in'", (peer,))

    def to_resend(self, peer, max_attempts, newer_than):
        return [self._out(r) for r in self._all(
            "SELECT * FROM messages WHERE peer=? AND dir='out' AND state='failed' AND attempts<? AND t>? ORDER BY t", (peer, max_attempts, newer_than))]

    def unfinished_outbound(self):
        return self._all("SELECT hash FROM messages WHERE dir='out' AND state IN ('queued', 'sending', 'sent')")
