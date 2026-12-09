"""Page hosting: this node serves pages (Micron, as Nomad Network nodes do) and files to Nomad Network clients,
MeshChat and Loom's own Pages plugin, at the "nomadnetwork.node" destination of this node's identity.

Pages are written in the panel's editor, with a preview. They are served as they are: pages that run programs
(Nomad Network's executable pages) are not supported, so nothing a visitor sends runs anything here."""
import base64, json, os, re, threading, time

PLUGIN = {"requires": ["identity:use", "settings:read", "network:raw"], "id": "page_host", "title": "Page hosting",
          "description": "Serve pages and files from this node to Nomad Network and MeshChat users, with an editor.",
          "panel": "page_host.html"}

NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
MAX_PAGE, MAX_FILE, MAX_FILES = 200_000, 25 * 1024 * 1024, 200
DEFAULTS = {"name": "", "announce_every_min": 360}
WELCOME = """>Welcome

This node is run with MeshFu Loom.

`!Pages`!
`[About this node`:/page/about.mu]

-
"""


class PageHost:
    def __init__(self, loom):
        self.loom, self.RNS, self.engine = loom, loom.RNS, loom.engine
        self.pages_dir = os.path.join(loom.data_dir, "pages")
        self.files_dir = os.path.join(loom.data_dir, "files")
        for d in (self.pages_dir, self.files_dir):
            os.makedirs(d, mode=0o700, exist_ok=True)
        if not os.listdir(self.pages_dir):
            self._write(os.path.join(self.pages_dir, "index.mu"), WELCOME.encode())
        self.path = os.path.join(loom.data_dir, "settings.json")
        self.cfg = dict(DEFAULTS)
        if os.path.isfile(self.path):
            with open(self.path, encoding="utf-8") as fh:
                self.cfg.update({k: v for k, v in json.load(fh).items() if k in DEFAULTS})
        RNS = self.RNS
        self.dest = RNS.Destination(self.engine.identity, RNS.Destination.IN, RNS.Destination.SINGLE, "nomadnetwork", "node")
        self.served, self.counts, self.running = set(), {"pages": 0, "files": 0}, True
        self._register()
        self.announce()
        r = loom.router
        for path, fn, methods in (("/status", self.status, ["GET"]), ("/pages", self.pages, ["GET"]), ("/pages/{name}", self.page, ["GET"]),
                                  ("/pages/{name}", self.put_page, ["PUT"]), ("/pages/{name}", self.delete_page, ["DELETE"]),
                                  ("/files", self.files, ["GET"]), ("/files", self.put_file, ["POST"]), ("/files/{name}", self.delete_file, ["DELETE"]),
                                  ("/settings", self.set, ["PUT"]), ("/announce", self.announce_now, ["POST"])):
            r.add_api_route(path, fn, methods=methods)
        threading.Thread(target=self._timer, daemon=True, name="loom-pages-announce").start()

    # ---- serving
    def _name(self, name, ext=None):
        name = str(name or "")
        if not NAME.match(name) or ".." in name or (ext and not name.endswith(ext)):
            raise self.engine.Error("A name is letters, digits, dots, dashes and underscores%s." % (", ending in " + ext if ext else ""))
        return name

    def _register(self):
        want = {"/page/" + n for n in os.listdir(self.pages_dir) if NAME.match(n) and n.endswith(".mu")} | \
               {"/file/" + n for n in os.listdir(self.files_dir) if NAME.match(n)}
        for path in self.served - want:
            try:
                self.dest.deregister_request_handler(path)
            except Exception:
                pass
        for path in want - self.served:
            self.dest.register_request_handler(path, response_generator=self._answer, allow=self.RNS.Destination.ALLOW_ALL)
        self.served = want

    def _answer(self, path, data, request_id, link_id, remote_identity, requested_at):
        try:
            kind, name = path.split("/")[1], path.split("/", 2)[2]
            folder = self.pages_dir if kind == "page" else self.files_dir
            path = os.path.join(folder, self._name(name))
            self.counts["pages" if kind == "page" else "files"] += 1
            if kind == "file":                      # as Nomad Network nodes send files: a stream, with its name alongside
                return [open(path, "rb"), {"name": name.encode("utf-8")}]
            with open(path, "rb") as fh:
                return fh.read()
        except Exception:
            return None

    def announce(self):
        name = self.cfg["name"] or self.loom.settings["name"] or "MeshFu Loom node"
        self.dest.announce(app_data=name.encode("utf-8"))

    def announce_now(self):
        self.announce()
        return {"announced": True}

    def _timer(self):
        last = time.time()
        while self.running:
            time.sleep(20)
            every = int(self.cfg["announce_every_min"])
            if every and time.time() - last > every * 60:
                last = time.time()
                try:
                    self.announce()
                except Exception:
                    pass

    @staticmethod
    def _write(path, data):
        tmp = path + ".new"
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
        os.replace(tmp, path)

    # ---- API
    def status(self):
        return {"address": self.dest.hash.hex(), "name": self.cfg["name"] or self.loom.settings["name"] or "MeshFu Loom node",
                "settings": self.cfg, "served": dict(self.counts)}

    def pages(self):
        out = []
        for n in sorted(os.listdir(self.pages_dir)):
            if NAME.match(n) and n.endswith(".mu"):
                st = os.stat(os.path.join(self.pages_dir, n))
                out.append({"name": n, "size": st.st_size, "t": st.st_mtime, "path": "/page/" + n})
        return {"pages": out}

    def page(self, name: str):
        with open(os.path.join(self.pages_dir, self._name(name, ".mu")), "rb") as fh:
            return {"name": name, "content": fh.read().decode("utf-8", "replace")}

    def put_page(self, name: str, body: dict):
        name = self._name(name, ".mu")
        data = str(body.get("content") or "").replace("\r\n", "\n").encode("utf-8")
        if len(data) > MAX_PAGE:
            raise self.engine.Error("A page can be up to %d KB." % (MAX_PAGE // 1000))
        self._write(os.path.join(self.pages_dir, name), data)
        self._register()
        return {"name": name, "size": len(data), "path": "/page/" + name}

    def delete_page(self, name: str):
        path = os.path.join(self.pages_dir, self._name(name, ".mu"))
        if name == "index.mu":
            raise self.engine.Error("The start page (index.mu) is what visitors see first; edit it instead.")
        if os.path.isfile(path):
            os.remove(path)
        self._register()
        return {"ok": True}

    def files(self):
        out = []
        for n in sorted(os.listdir(self.files_dir)):
            if NAME.match(n):
                st = os.stat(os.path.join(self.files_dir, n))
                out.append({"name": n, "size": st.st_size, "t": st.st_mtime, "path": "/file/" + n})
        return {"files": out}

    def put_file(self, body: dict):
        name = self._name(body.get("name"))
        try:
            data = base64.b64decode(body.get("data_b64") or "", validate=True)
        except ValueError:
            raise self.engine.Error("The file was not received completely.")
        if not data or len(data) > MAX_FILE:
            raise self.engine.Error("A file is 1 byte to %d MB." % (MAX_FILE // 1048576))
        if len(os.listdir(self.files_dir)) >= MAX_FILES and not os.path.exists(os.path.join(self.files_dir, name)):
            raise self.engine.Error("Up to %d files." % MAX_FILES)
        self._write(os.path.join(self.files_dir, name), data)
        self._register()
        return {"name": name, "size": len(data), "path": "/file/" + name}

    def delete_file(self, name: str):
        path = os.path.join(self.files_dir, self._name(name))
        if os.path.isfile(path):
            os.remove(path)
        self._register()
        return {"ok": True}

    def set(self, body: dict):
        if "name" in body:
            n = " ".join(str(body["name"] or "").split())[:40]
            if any(ord(c) < 32 for c in n):
                raise self.engine.Error("The name has characters that cannot be used.")
            self.cfg["name"] = n
        if "announce_every_min" in body:
            self.cfg["announce_every_min"] = max(0, min(int(body["announce_every_min"]), 24 * 60))
        self._write(self.path, json.dumps(self.cfg, indent=1).encode())
        self.announce()
        return self.status()

    def stop(self):
        self.running = False
        try:
            self.RNS.Transport.deregister_destination(self.dest)
        except Exception:
            pass


def setup(loom):
    return PageHost(loom)
