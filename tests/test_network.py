"""Loom nodes on one machine, linked over TCP: messages, replies, reactions, files, waiting messages, restarts,
the propagation fallback through a real LXMF propagation node (lxmd), and the pages plugin.

Each node is a real `meshfu-loom serve` process (Reticulum allows one instance per process)."""
import base64, json, os, shutil, socket, subprocess, sys, threading, time

import httpx
import pytest

PY = sys.executable


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait(fn, seconds=30, every=0.3):
    end = time.time() + seconds
    while time.time() < end:
        try:
            v = fn()
            if v:
                return v
        except Exception:
            pass
        time.sleep(every)
    return None


class Node:
    def __init__(self, folder, name, interfaces, **settings):
        self.dir, self.port, self.token = folder, free_port(), "tok-" + name
        init = dict({"public": False, "name": name, "interfaces": interfaces}, **settings)
        self.proc = subprocess.Popen([PY, "-m", "meshfu_loom", "serve", "--data", folder, "--port", str(self.port), "--token", self.token,
                                      "--init", json.dumps(init)], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        self.lines, self.ready = [], threading.Event()
        threading.Thread(target=self._read, daemon=True).start()
        assert self.ready.wait(40), "\n".join(self.lines[-30:])
        self.http = httpx.Client(base_url="http://127.0.0.1:%d" % self.port, headers={"Authorization": "Bearer " + self.token}, timeout=30)
        assert wait(lambda: self.http.get("/api/hello").status_code == 200, 10)
        self.address = self.http.get("/api/identity").json()["address"]

    def _read(self):
        for line in self.proc.stdout:
            self.lines.append(line.rstrip())
            if line.startswith("LOOM READY"):
                self.ready.set()

    def get(self, path, **params):
        r = self.http.get(path, params=params)
        r.raise_for_status()
        return r.json()

    def post(self, path, body=None, ok=True):
        r = self.http.post(path, json=body if body is not None else {})
        if ok:
            assert r.status_code == 200, r.text
        return r

    def messages(self, peer):
        return self.get("/api/messages", peer=peer)["messages"]

    def knows(self, other):
        return any(p["hash"] == other.address for p in self.get("/api/peers")["peers"])

    def stop(self):
        self.proc.terminate()
        try:
            self.proc.wait(10)
        except subprocess.TimeoutExpired:
            self.proc.kill()


@pytest.fixture
def net(tmp_path):
    started = []
    hub_port = free_port()

    def node(name, server=False, **settings):
        if server:
            ifaces = [{"name": "Hub", "type": "TCPServerInterface", "listen_ip": "127.0.0.1", "listen_port": hub_port}]
        else:
            ifaces = [{"name": "To hub", "type": "TCPClientInterface", "target_host": "127.0.0.1", "target_port": hub_port}]
        n = Node(str(tmp_path / name), name, ifaces, **settings)
        started.append(n)
        return n

    node.hub_port, node.tmp, node.started = hub_port, tmp_path, started
    yield node
    for n in started:
        n.stop()


def test_messages_replies_reactions_files(net):
    a = net("Alpha", server=True, transport=True)
    b = net("Bravo")
    assert wait(lambda: b.knows(a) and a.knows(b))
    m = b.post("/api/messages", {"peer": a.address, "text": "hello"}).json()
    assert m["dir"] == "out" and m["state"] in ("queued", "sending", "sent", "delivered")
    assert wait(lambda: b.messages(a.address)[-1]["state"] == "delivered")
    got = wait(lambda: a.messages(b.address))
    h = got[-1]["hash"]
    assert got[-1]["content"] == "hello" and got[-1]["dir"] == "in"
    a.post("/api/messages", {"peer": b.address, "text": "hi", "reply_to": h})
    a.post("/api/messages", {"peer": b.address, "reaction": {"to": h, "emoji": "👍"}})
    a.post("/api/messages", {"peer": b.address, "text": "file", "files": [{"name": "../../x.txt", "data_b64": base64.b64encode(b"z" * 5000).decode()}]})
    inbox = wait(lambda: (lambda ms: ms if len([x for x in ms if x["dir"] == "in"]) == 3 else None)(b.messages(a.address)))
    reply = [x for x in inbox if x["content"] == "hi"][0]
    assert reply["reply_to"] == h and reply["reply_quote"] == "hello"
    react = [x for x in inbox if x["reaction"]][0]
    assert react["reaction_to"] == h and react["reaction"] == "👍"
    f = [x for x in inbox if x["files"]][0]["files"][0]
    assert f["name"] == "x.txt" and f["size"] == 5000                       # no folders from a sender's name
    assert len(b.http.get("/api/files/" + f["id"]).content) == 5000
    conv = b.get("/api/conversations")["conversations"][0]
    assert conv["unread"] == 2 and conv["name"] == "Alpha"                  # a reaction is not an unread message
    assert httpx.get("http://127.0.0.1:%d/api/status" % b.port).status_code == 401


def test_waiting_message_goes_when_peer_is_heard(net):
    a = net("Alpha", server=True, transport=True)
    b = net("Bravo")
    # an address that exists but has not been heard yet: Charlie's, made before Charlie starts
    c_dir = str(net.tmp / "Charlie")
    os.makedirs(c_dir)
    c_addr = b.post("/api/identities", {}).json()
    key = b.post("/api/identities/%s/export" % c_addr["identity"], {"confirm": "EXPORT"}).json()["base32"]
    b.http.delete("/api/identities/%s" % c_addr["identity"])
    m = b.post("/api/messages", {"peer": c_addr["address"], "text": "are you there?"}).json()
    assert m["state"] == "waiting"
    c = Node(c_dir, "Charlie", [{"name": "To hub", "type": "TCPClientInterface", "target_host": "127.0.0.1", "target_port": net.hub_port}])
    net.started.append(c)
    imported = c.post("/api/identities", {"key": key}).json()
    assert imported["address"] == c_addr["address"]
    c.post("/api/identities/%s/use" % imported["identity"])
    c.post("/api/restart")
    assert wait(lambda: c.get("/api/identity")["address"] == c_addr["address"], 40)
    assert wait(lambda: any(x["content"] == "are you there?" for x in c.messages(b.address)), 60)
    assert wait(lambda: b.messages(c_addr["address"])[-1]["state"] == "delivered", 30)
    assert not any(x["hash"].startswith("w") for x in b.messages(c_addr["address"]))   # the waiting copy was replaced


def test_interfaces_and_restart(net):
    a = net("Alpha", server=True)
    pid = a.proc.pid
    assert a.get("/api/status")["pending_restart"] == []
    r = a.http.post("/api/interfaces", json={"type": "TCPClientInterface", "name": "Bad", "target_host": "not a host!"})
    assert r.status_code == 400 and "host" in r.json()["detail"]
    r = a.http.post("/api/interfaces", json={"type": "RNodeInterface", "name": "Too loud", "port": "/dev/ttyUSB9", "region": "eu868",
                                             "frequency": 868100000, "bandwidth": 125000, "txpower": 20, "spreadingfactor": 8, "codingrate": 5})
    assert r.status_code == 400 and "14 dBm" in r.json()["detail"]
    a.post("/api/interfaces", {"type": "AutoInterface", "name": "Local", "group_id": "loomtest", "enabled": False})
    a.post("/api/interfaces", {"type": "UDPInterface", "name": "UDP", "listen_ip": "127.0.0.1", "listen_port": free_port(),
                               "forward_ip": "127.0.0.1", "forward_port": free_port(), "network_name": "team", "passphrase": "s3cret pass"})
    assert a.get("/api/status")["pending_restart"] == ["interfaces"]
    listed = a.get("/api/interfaces")["interfaces"]
    udp = [i for i in listed if i["name"] == "UDP"][0]
    assert udp["passphrase"] is None and udp["passphrase_set"]               # the passphrase never leaves Loom
    a.post("/api/restart")
    assert wait(lambda: a.get("/api/status")["pending_restart"] == [] and any(i["name"] == "UDP" and i["live"] and i["live"]["online"]
                                                                              for i in a.get("/api/interfaces")["interfaces"]), 40)
    assert a.proc.poll() is None and a.proc.pid == pid                       # restarted in place
    cfg = open(os.path.join(a.dir, "rns", "config")).read()
    assert "s3cret pass" in cfg and "network_name = team" in cfg
    assert os.stat(os.path.join(a.dir, "rns", "config")).st_mode & 0o077 == 0
    # keep the passphrase when an edit leaves it out
    a.http.put("/api/interfaces/UDP", json=dict(udp, enabled=True, passphrase=None, live=None))
    assert "s3cret pass" in open(os.path.join(a.dir, "settings.json")).read()


def test_propagation_fallback_through_lxmd(net, tmp_path):
    a = net("Alpha", server=True, transport=True)
    # a real LXMF propagation node on the hub
    lx, rn = tmp_path / "lxmd", tmp_path / "lxmd-rns"
    lx.mkdir()
    rn.mkdir()
    (rn / "config").write_text("[reticulum]\n  enable_transport = No\n  share_instance = No\n  instance_name = lxmdtest\n[logging]\n  loglevel = 2\n"
                               "[interfaces]\n  [[To hub]]\n    type = TCPClientInterface\n    enabled = yes\n    target_host = 127.0.0.1\n"
                               "    target_port = %d\n" % net.hub_port)
    (lx / "config").write_text("[propagation]\nenable_node = yes\nannounce_interval = 1\nannounce_at_start = yes\nautopeer = no\n"
                               "propagation_stamp_cost_target = 13\n[lxmf]\ndisplay_name = Test store\nannounce_at_start = no\n[logging]\nloglevel = 2\n")
    lxmd = subprocess.Popen([os.path.join(os.path.dirname(PY), "lxmd"), "--config", str(lx), "--rnsconfig", str(rn), "-p"],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        b = net("Bravo")
        assert wait(lambda: b.get("/api/propagation")["heard"], 60), "the propagation node was not heard"
        assert wait(lambda: b.get("/api/propagation")["node"], 20), "not chosen by itself"
        c = net("Charlie")
        assert wait(lambda: b.knows(c), 30)
        c.stop()                                                                    # Charlie goes away
        time.sleep(2)
        m = b.post("/api/messages", {"peer": c.address, "text": "for later", "method": "direct"}).json()
        assert wait(lambda: b.messages(c.address)[-1]["state"] == "stored", 240), b.messages(c.address)[-1]
        # Charlie comes back and collects
        c2 = Node(c.dir, "Charlie", [{"name": "To hub", "type": "TCPClientInterface", "target_host": "127.0.0.1", "target_port": net.hub_port}])
        net.started.append(c2)
        assert wait(lambda: c2.get("/api/propagation")["node"], 60)
        c2.post("/api/propagation/sync")
        assert wait(lambda: any(x["content"] == "for later" and x["method"] == "propagated" for x in c2.messages(b.address)), 90)
    finally:
        lxmd.terminate()
        lxmd.wait(10)


def test_pages_plugin(net, tmp_path):
    a = net("Alpha", server=True, transport=True)
    b = net("Bravo")
    # a small Nomad Network-style page server on the hub
    script = tmp_path / "pageserver.py"
    script.write_text('''
import RNS, sys, time
r = RNS.Reticulum(configdir=sys.argv[1])
ident = RNS.Identity()
d = RNS.Destination(ident, RNS.Destination.IN, RNS.Destination.SINGLE, "nomadnetwork", "node")
d.register_request_handler("/page/index.mu", response_generator=lambda path, data, rid, lid, ri, at: b">Hello from a page", allow=RNS.Destination.ALLOW_ALL)
d.register_request_handler("/file/a.txt", response_generator=lambda path, data, rid, lid, ri, at: [b"a.txt", b"abc"], allow=RNS.Destination.ALLOW_ALL)
while True:
    d.announce(app_data=b"Test pages")
    time.sleep(3)
''')
    rn = tmp_path / "pages-rns"
    rn.mkdir()
    (rn / "config").write_text("[reticulum]\n  share_instance = No\n  instance_name = pagestest\n[logging]\n  loglevel = 2\n[interfaces]\n"
                               "  [[To hub]]\n    type = TCPClientInterface\n    enabled = yes\n    target_host = 127.0.0.1\n    target_port = %d\n" % net.hub_port)
    srv = subprocess.Popen([PY, str(script), str(rn)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        nodes = wait(lambda: b.get("/api/plugins/pages/nodes"), 40)
        assert nodes and nodes[0]["name"] == "Test pages"
        ask = b.post("/api/plugins/pages/ask", {"node": nodes[0]["hash"]}).json()["ask"]
        page = wait(lambda: b.get("/api/plugins/pages/answer/%d" % ask), 60)
        assert page["ok"] and page["text"] == ">Hello from a page"
        ask = b.post("/api/plugins/pages/ask", {"node": nodes[0]["hash"], "path": "/file/a.txt"}).json()["ask"]
        got = wait(lambda: b.get("/api/plugins/pages/answer/%d" % ask), 60)
        assert got["ok"] and got["file"]["name"] == "a.txt" and b.http.get("/api/files/" + got["file"]["id"]).content == b"abc"
        assert b.http.post("/api/plugins/pages/ask", json={"node": nodes[0]["hash"], "path": "/page/../../etc"}).status_code == 400
    finally:
        srv.terminate()
        srv.wait(10)


@pytest.mark.skipif(not os.environ.get("LOOM_OLD_LXMD"), reason="set LOOM_OLD_LXMD to an lxmd from LXMF 1.2 to run this")
def test_an_older_propagation_node_is_remembered(net, tmp_path):
    """LXMF before 1.3 takes only the older kind of propagation stamp and throttles a sender that sends the new kind.
    The first message is refused and sent again with the older kind; the node is remembered, so the next one goes
    with the older kind at once."""
    a = net("Alpha", server=True, transport=True)
    lx, rn = tmp_path / "lxmd", tmp_path / "lxmd-rns"
    lx.mkdir()
    rn.mkdir()
    (rn / "config").write_text("[reticulum]\n  enable_transport = No\n  share_instance = No\n  instance_name = oldlxmd\n[logging]\n  loglevel = 2\n"
                               "[interfaces]\n  [[To hub]]\n    type = TCPClientInterface\n    enabled = yes\n    target_host = 127.0.0.1\n"
                               "    target_port = %d\n" % net.hub_port)
    (lx / "config").write_text("[propagation]\nenable_node = yes\nannounce_interval = 1\nannounce_at_start = yes\nautopeer = no\n"
                               "propagation_stamp_cost_target = 13\n[lxmf]\ndisplay_name = Old store\nannounce_at_start = no\n[logging]\nloglevel = 4\n")
    out = open(tmp_path / "lxmd.out", "w")
    lxmd = subprocess.Popen([os.environ["LOOM_OLD_LXMD"], "--config", str(lx), "--rnsconfig", str(rn), "-p", "-v", "-v"], stdout=out, stderr=subprocess.STDOUT)
    try:
        b = net("Bravo")
        assert wait(lambda: b.get("/api/propagation")["node"], 90), "the old propagation node was not chosen"
        pn = b.get("/api/propagation")["node"]
        c = net("Charlie")
        assert wait(lambda: b.knows(c), 30)
        b.post("/api/messages", {"peer": c.address, "text": "first", "method": "propagated"})
        assert wait(lambda: b.messages(c.address)[-1]["state"] == "stored", 240), b.messages(c.address)[-1]
        assert pn in b.get("/api/settings")["pn_legacy"]
        st = b.get("/api/propagation")
        assert st["older_stamps"] is True and st["refused_since_start"] == 1
        b.post("/api/messages", {"peer": c.address, "text": "second", "method": "propagated"})
        assert wait(lambda: b.messages(c.address)[-1]["state"] == "stored", 120), b.messages(c.address)[-1]
        assert b.get("/api/propagation")["refused_since_start"] == 1     # no refusal (and no throttling) the second time
    finally:
        lxmd.terminate()
        lxmd.wait(10)
