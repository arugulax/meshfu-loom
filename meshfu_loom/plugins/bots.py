"""Bots: answers by rule. A rule matches a message's text (exactly, at its start, or anywhere in it), from anyone or
from favourites only, and answers with a text; "{name}", "{hops}" and "{time}" are filled in. An away message answers
each person once a day. "ping" answers with how far the sender is.

Never more than three answers a minute to one person, and never an answer to an answer, so two bots cannot talk
to each other for ever."""
import collections, json, os, re, threading, time

PLUGIN = {"requires": ["messages:read", "messages:send"], "id": "bots", "title": "Bots", "description": "Answer messages by rules, with an away message.", "panel": "bots.html"}
DEFAULTS = {"rules": [], "away": "", "ping": True}
WHEN = ("exact", "starts", "contains")
MARK = "⁣"                    # an invisible separator at the end of an answer: an answer is never answered


class Bots:
    def __init__(self, loom):
        self.loom, self.engine = loom, loom.engine
        self.path = os.path.join(loom.data_dir, "settings.json")
        self.cfg = dict(DEFAULTS)
        if os.path.isfile(self.path):
            with open(self.path, encoding="utf-8") as fh:
                self.cfg.update({k: v for k, v in json.load(fh).items() if k in DEFAULTS})
        self.sent = collections.defaultdict(collections.deque)
        self.away_t = {}
        self.log = collections.deque(maxlen=100)
        r = loom.router
        r.add_api_route("/settings", self.get, methods=["GET"])
        r.add_api_route("/settings", self.set, methods=["PUT"])
        r.add_api_route("/log", lambda: {"log": list(self.log)}, methods=["GET"])

    def _allowed(self, peer):
        q, now = self.sent[peer], time.time()
        while q and now - q[0] > 60:
            q.popleft()
        if len(q) >= 3:
            return False
        q.append(now)
        return True

    def _fill(self, text, peer):
        p = self.engine.store.peer(peer) or {}
        return (text.replace("{name}", p.get("name") or "there").replace("{hops}", str(p.get("hops") if p.get("hops") is not None else "?"))
                .replace("{time}", time.strftime("%H:%M")))

    def answer_for(self, text, peer):
        t = (text or "").strip()
        low = t.lower()
        fav = bool((self.engine.store.peer(peer) or {}).get("favorite"))
        for r in self.cfg["rules"]:
            if r.get("from") == "favorites" and not fav:
                continue
            m = r["match"].lower()
            if (r["when"] == "exact" and low == m) or (r["when"] == "starts" and low.startswith(m)) or (r["when"] == "contains" and m in low):
                return self._fill(r["reply"], peer)
        if self.cfg["ping"] and low == "ping":
            return self._fill("pong: you are {hops} hops away from me.", peer)
        if self.cfg["away"] and time.time() - self.away_t.get(peer, 0) > 86400:
            self.away_t[peer] = time.time()
            return self._fill(self.cfg["away"], peer)
        return None

    def on_message(self, row, msg):
        if row.get("dir") != "in" or row.get("reaction_to") or row.get("grp") or not row.get("content"):
            return
        if row["content"].endswith(MARK):
            return
        reply = self.answer_for(row["content"], row["peer"])
        if not reply or not self._allowed(row["peer"]):
            return
        self.log.appendleft({"t": time.time(), "peer": row["peer"], "got": row["content"][:100], "answered": reply[:100]})

        def go():
            try:
                self.engine.send(row["peer"], text=reply[:2000] + MARK, reply_to=row["hash"])
            except Exception as e:
                self.loom.emit("error", {"text": str(e)[:200]})
        threading.Thread(target=go, daemon=True).start()

    def get(self):
        return self.cfg

    def set(self, body: dict):
        c = dict(self.cfg)
        if "rules" in body:
            rules = []
            for r in body["rules"] or []:
                if not isinstance(r, dict) or r.get("when") not in WHEN or not str(r.get("match") or "").strip() or not str(r.get("reply") or "").strip():
                    raise self.engine.Error("A rule has when (exact, starts or contains), match and reply.")
                rules.append({"when": r["when"], "match": str(r["match"]).strip()[:100], "reply": str(r["reply"]).strip()[:1000],
                              "from": "favorites" if r.get("from") == "favorites" else "anyone"})
            c["rules"] = rules[:50]
        if "away" in body:
            c["away"] = str(body["away"] or "").strip()[:500]
        if "ping" in body:
            c["ping"] = bool(body["ping"])
        self.cfg = c
        tmp = self.path + ".new"
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(c, fh, indent=1)
        os.replace(tmp, self.path)
        return c


def setup(loom):
    return Bots(loom)
