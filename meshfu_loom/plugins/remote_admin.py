"""Remote administration: run a command on another Reticulum node, and (only when switched on) let chosen people run
commands on this one. It speaks rnx's protocol (the "rnx.execute" destination, request path "command"), so the rnx
tool that comes with Reticulum works from either end.

Two switches, both off at first: the plugin itself, and "accept commands". Each person allowed in is either an
administrator (any command) or limited to an exact list of commands. Commands run as the user this node runs as,
without a shell (no pipes, no ";"), with a time limit. Every command received is written to the log, allowed or not."""
import collections, json, os, re, shlex, subprocess, threading, time

PLUGIN = {"requires": ["identity:use", "messages:read", "network:raw"], "id": "remote_admin", "title": "Remote administration",
          "description": "Run commands on other Reticulum nodes, and let chosen people run commands here (rnx).", "panel": "remote_admin.html"}
DEFAULTS = {"accept": False, "allowed": [], "max_timeout_s": 60}
LEVELS = ("admin", "limited")
HASH = re.compile(r"^[0-9a-f]{32}$")
OUT_LIMIT = 64 * 1024
LOG_KEEP = 200


class RemoteAdmin:
    def __init__(self, loom):
        self.loom, self.engine, self.RNS = loom, loom.engine, loom.RNS
        self.path = os.path.join(loom.data_dir, "settings.json")
        self.log_path = os.path.join(loom.data_dir, "commands.log")
        self.cfg = dict(DEFAULTS)
        if os.path.isfile(self.path):
            with open(self.path, encoding="utf-8") as fh:
                self.cfg.update({k: v for k, v in json.load(fh).items() if k in DEFAULTS})
        self.log = collections.deque(maxlen=LOG_KEEP)
        self.lock = threading.Lock()
        self.links = {}
        RNS = self.RNS
        self.dest = RNS.Destination(self.engine.identity, RNS.Destination.IN, RNS.Destination.SINGLE, "rnx", "execute")
        self.dest.set_link_established_callback(self._link_up)
        self._apply()
        r = loom.router
        for path, fn, methods in (("/settings", self.get, ["GET"]), ("/settings", self.set, ["PUT"]), ("/allowed", self.allow, ["POST"]),
                                  ("/allowed/{ident}", self.disallow, ["DELETE"]), ("/run", self.run, ["POST"]), ("/log", self.get_log, ["GET"])):
            r.add_api_route(path, fn, methods=methods)

    # ---- accepting commands
    def _apply(self):
        """(Re)register the request handler: only while "accept" is on, and only for the people allowed in."""
        RNS = self.RNS
        try:
            self.dest.deregister_request_handler("command")
        except Exception:
            pass
        allowed = [bytes.fromhex(a["identity"]) for a in self.cfg["allowed"]]
        if self.cfg["accept"] and allowed:
            self.dest.register_request_handler("command", response_generator=self._execute, allow=RNS.Destination.ALLOW_LIST, allowed_list=allowed)
            try:
                self.dest.announce()                    # as rnx -l does: the senders can find the way here at once
            except Exception:
                pass

    def _link_up(self, link):
        link.set_remote_identified_callback(self._identified)

    def _identified(self, link, identity):
        if not self.cfg["accept"] or not self._who(identity.hash.hex()):
            self._audit(identity.hash.hex(), None, False, "not allowed; link closed")
            link.teardown()

    def _who(self, ident_hex):
        return next((a for a in self.cfg["allowed"] if a["identity"] == ident_hex), None)

    def _audit(self, ident_hex, command, ran, text):
        who = self._who(ident_hex or "") or {}
        row = {"t": time.time(), "dir": "in", "identity": ident_hex, "name": who.get("name"), "command": command, "ran": ran, "text": text[:300]}
        self.log.appendleft(row)
        try:
            fd = os.open(self.log_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
            with os.fdopen(fd, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(row) + "\n")
        except Exception:
            pass
        self.loom.emit("command", row)

    def _execute(self, path, data, request_id, link_id, remote_identity, requested_at):
        """rnx's request: [command bytes, timeout, stdout limit, stderr limit, stdin]; answer [executed, return value,
        stdout, stderr, stdout length, stderr length, started, concluded]."""
        ident = remote_identity.hash.hex() if remote_identity else None
        started = time.time()
        result = [False, None, None, None, None, None, started, None]
        try:
            command = bytes(data[0]).decode("utf-8").strip()
        except Exception:
            self._audit(ident, None, False, "unreadable request")
            return result
        who = self._who(ident or "")
        if not self.cfg["accept"] or not who:
            self._audit(ident, command, False, "not allowed")
            return result
        if who["level"] != "admin" and command not in who["commands"]:
            self._audit(ident, command, False, "not among this person's commands")
            result[3] = b"This command is not allowed for you on this node.\n"
            return result
        try:
            want = data[1]
            timeout = max(1, min(int(want if want is not None else self.cfg["max_timeout_s"]), int(self.cfg["max_timeout_s"])))
            o_limit = min(int(data[2]) if data[2] is not None else OUT_LIMIT, OUT_LIMIT)
            e_limit = min(int(data[3]) if data[3] is not None else OUT_LIMIT, OUT_LIMIT)
            stdin = data[4] if isinstance(data[4], (bytes, bytearray)) else None
            p = subprocess.run(shlex.split(command), input=stdin, capture_output=True, timeout=timeout)
            result[0], result[1] = True, p.returncode
            result[2], result[3] = p.stdout[:o_limit], p.stderr[:e_limit]
            result[4], result[5] = len(p.stdout), len(p.stderr)
            result[7] = time.time()
            self._audit(ident, command, True, "exit %d" % p.returncode)
        except subprocess.TimeoutExpired:
            result[0], result[3] = True, b"Timed out.\n"
            self._audit(ident, command, True, "timed out")
        except Exception as e:
            result[3] = str(e).encode()[:500]
            self._audit(ident, command, False, "could not run: %s" % e)
        return result

    # ---- running a command elsewhere
    def _target(self, dest):
        """An rnx destination, or a person's LXMF address (the rnx destination of the same identity)."""
        RNS = self.RNS
        d = bytes.fromhex(dest)
        ident = RNS.Identity.recall(d)
        if ident is None:
            RNS.Transport.request_path(d)
            t = time.time()
            while ident is None and time.time() - t < 20:
                time.sleep(0.3)
                ident = RNS.Identity.recall(d)
        if ident is None:
            raise self.engine.Error("This node's identity is not known yet. Wait for its announce, or add it as a contact.")
        rnx = RNS.Destination.hash(ident, "rnx", "execute")
        return ident, rnx

    def run(self, body: dict):
        """{"dest": an rnx destination or a person's address, "command", "timeout"}: runs it there and returns the output."""
        RNS = self.RNS
        dest = str(body.get("dest") or "").strip().lower()
        command = str(body.get("command") or "").strip()
        if not HASH.match(dest):
            raise self.engine.Error("A destination is 32 hex digits.")
        if not command or len(command) > 1000:
            raise self.engine.Error("A command is 1 to 1000 characters.")
        timeout = max(1, min(int(body.get("timeout") or 30), 300))
        ident, rnx = self._target(dest)
        t = time.time()                                  # over several radio hops the answer to a path request can take a minute
        while not RNS.Transport.has_path(rnx) and time.time() - t < 90:
            if int(time.time() - t) % 30 == 0:
                RNS.Transport.request_path(rnx)
            time.sleep(1)
        if not RNS.Transport.has_path(rnx):
            raise self.engine.Error("No way to that node's command address is known. It accepts no commands, or it is out of reach.")
        out = RNS.Destination(ident, RNS.Destination.OUT, RNS.Destination.SINGLE, "rnx", "execute")
        row = {"t": time.time(), "dir": "out", "dest": dest, "command": command}
        link = RNS.Link(out)
        t = time.time()
        while link.status != RNS.Link.ACTIVE and time.time() - t < max(60, timeout):
            if link.status == RNS.Link.CLOSED:
                break
            time.sleep(0.2)
        if link.status != RNS.Link.ACTIVE:
            self.log.appendleft(dict(row, ran=False, text="no link"))
            raise self.engine.Error("Could not reach the node (no link).")
        try:
            link.identify(self.engine.identity)
            done = threading.Event()
            receipt = link.request("command", data=[command.encode("utf-8"), timeout, OUT_LIMIT, OUT_LIMIT, None],
                                   response_callback=lambda r: done.set(), failed_callback=lambda r: done.set(), timeout=timeout + link.rtt * 4 + 10)
            done.wait(timeout + 60)
            resp = receipt.response if receipt and receipt.status == RNS.RequestReceipt.READY else None
        finally:
            link.teardown()
        if resp is None:
            self.log.appendleft(dict(row, ran=False, text="no answer"))
            raise self.engine.Error("No answer. The node may not accept commands from this node's identity.")
        executed, retval, so, se = resp[0], resp[1], resp[2] or b"", resp[3] or b""
        dec = lambda b: bytes(b).decode("utf-8", "replace")
        res = {"executed": bool(executed), "exit": retval, "stdout": dec(so), "stderr": dec(se),
               "stdout_cut": bool(resp[4] and resp[4] > len(so)), "stderr_cut": bool(resp[5] and resp[5] > len(se))}
        if not executed and not res["stderr"]:
            res["stderr"] = "The node did not run the command (not allowed there, or it could not be started)."
        self.log.appendleft(dict(row, ran=bool(executed), text=("exit %s" % retval) if executed else "not run"))
        return res

    # ---- settings
    def _save(self):
        tmp = self.path + ".new"
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(self.cfg, fh, indent=1)
        os.replace(tmp, self.path)
        self._apply()

    def get(self):
        return dict(self.cfg, my_identity=self.engine.identity.hash.hex(), rnx_destination=self.dest.hash.hex(), levels=list(LEVELS))

    def set(self, body: dict):
        if "accept" in body:
            self.cfg["accept"] = bool(body["accept"])
        if "max_timeout_s" in body:
            self.cfg["max_timeout_s"] = max(5, min(int(body["max_timeout_s"]), 600))
        self._save()
        return self.get()

    def allow(self, body: dict):
        """{"id": a person's or node's address, or an identity (32 hex), "name", "level": admin or limited, "commands": [...]}.
        An address heard before stands for the identity behind it; anything else is taken as an identity."""
        given = str(body.get("id") or body.get("identity") or body.get("peer") or "").strip().lower()
        if not HASH.match(given):
            raise self.engine.Error("Give the identity (32 hex digits) or an address.")
        got = self.RNS.Identity.recall(bytes.fromhex(given))
        ident, peer = (got.hash.hex(), given) if got is not None else (given, None)
        if ident == self.engine.identity.hash.hex():
            raise self.engine.Error("That is this node's own identity.")
        level = body.get("level")
        if level not in LEVELS:
            raise self.engine.Error("The level is admin (any command) or limited (only the commands listed).")
        commands = []
        for c in body.get("commands") or []:
            c = str(c).strip()
            if c and len(c) <= 300 and c not in commands:
                commands.append(c)
        if level == "limited" and not commands:
            raise self.engine.Error("List the commands this person may run.")
        p = self.store_name(peer)
        row = {"identity": ident, "name": str(body.get("name") or p or "")[:60], "level": level, "commands": commands[:50] if level == "limited" else []}
        self.cfg["allowed"] = [a for a in self.cfg["allowed"] if a["identity"] != ident] + [row]
        self._save()
        return self.get()

    def store_name(self, peer):
        if not HASH.match(peer or ""):
            return None
        return (self.engine.store.peer(peer) or {}).get("name")

    def disallow(self, ident: str):
        self.cfg["allowed"] = [a for a in self.cfg["allowed"] if a["identity"] != ident.lower()]
        self._save()
        return self.get()

    def get_log(self):
        return {"log": list(self.log)}

    def stop(self):
        try:
            self.dest.deregister_request_handler("command")
            self.RNS.Transport.deregister_destination(self.dest)
        except Exception:
            pass


def setup(loom):
    return RemoteAdmin(loom)
