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
"""
MSG_COLS = ("hash", "peer", "dir", "t", "title", "content", "state", "method", "progress", "attempts", "last_try",
            "reply_to", "reply_quote", "reaction_to", "reaction", "files", "extra", "read")


class Store:
    def __init__(self, path):
        self.db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.lock = threading.RLock()
        with self.lock:
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.executescript(SCHEMA)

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
    def heard_peer(self, h, name, hops, via):
        now = time.time()
        with self.lock:
            old = self._one("SELECT name FROM peers WHERE hash=?", (h,))
            if old:
                self._run("UPDATE peers SET name=COALESCE(?, name), hops=?, via=?, last_t=?, announces=announces+1 WHERE hash=?",
                          (name, hops, via, now, h))
            else:
                self._run("INSERT INTO peers (hash, name, hops, via, first_t, last_t, announces) VALUES (?,?,?,?,?,?,1)",
                          (h, name, hops, via, now, now))
        return self.peer(h)

    def peer(self, h):
        return self._one("SELECT * FROM peers WHERE hash=?", (h,))

    def peers(self, q=None, limit=500):
        if q:
            like = "%" + q.replace("%", "") + "%"
            return self._all("SELECT * FROM peers WHERE name LIKE ? OR hash LIKE ? ORDER BY last_t DESC LIMIT ?", (like, like, limit))
        return self._all("SELECT * FROM peers ORDER BY last_t DESC LIMIT ?", (limit,))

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
        sql, args = "SELECT * FROM messages WHERE 1", []
        if peer:
            sql += " AND peer=?"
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
                            FROM messages m LEFT JOIN peers p ON p.hash=m.peer GROUP BY m.peer ORDER BY last_t DESC""")

    def mark_read(self, peer):
        self._run("UPDATE messages SET read=1 WHERE peer=? AND dir='in'", (peer,))

    def to_resend(self, peer, max_attempts, newer_than):
        return [self._out(r) for r in self._all(
            "SELECT * FROM messages WHERE peer=? AND dir='out' AND state='failed' AND attempts<? AND t>? ORDER BY t", (peer, max_attempts, newer_than))]

    def unfinished_outbound(self):
        return self._all("SELECT hash FROM messages WHERE dir='out' AND state IN ('queued', 'sending', 'sent')")
