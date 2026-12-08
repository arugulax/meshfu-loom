"""Plugins on real nodes: the propagation node (a Loom node as the area's mailbox) and plugin panels."""
import time

from test_network import Node, net, wait   # noqa: F401  (net is a fixture)


def test_propagation_node_plugin(net):
    a = net("Alpha", server=True, transport=True, plugins=["propagation_node"])
    st = a.get("/api/plugins/propagation_node/status")
    assert len(st["address"]) == 32 and st["stats"]["messagestore"]["count"] == 0
    assert a.http.get("/api/plugin-panels/propagation_node").text.lstrip().startswith("<!DOCTYPE html>")
    assert a.http.get("/api/plugin-panels/pages").status_code == 404                      # not running here
    assert a.http.put("/api/plugins/propagation_node/settings", json={"static_peers": ["nope"]}).status_code == 400
    st = a.http.put("/api/plugins/propagation_node/settings", json={"name": "Test mailbox", "storage_mb": 50, "announce_every_min": 1}).json()
    assert st["name"] == "Test mailbox" and st["stats"]["messagestore"]["limit"] == 50 * 1000 * 1000
    b = net("Bravo")
    assert wait(lambda: b.get("/api/propagation")["node"] == st["address"], 60), b.get("/api/propagation")
    assert [n for n in b.get("/api/propagation")["heard"] if n["hash"] == st["address"]][0]["name"] == "Test mailbox"
    c = net("Charlie")
    assert wait(lambda: b.knows(c), 30)
    c.stop()                                                                    # Charlie goes away
    time.sleep(2)
    b.post("/api/messages", {"peer": c.address, "text": "kept by a Loom node", "method": "direct"})
    assert wait(lambda: b.messages(c.address)[-1]["state"] == "stored", 240), b.messages(c.address)[-1]
    assert wait(lambda: a.get("/api/plugins/propagation_node/status")["stats"]["messagestore"]["count"] == 1, 20)
    c2 = Node(c.dir, "Charlie", [{"name": "To hub", "type": "TCPClientInterface", "target_host": "127.0.0.1", "target_port": net.hub_port}])
    net.started.append(c2)
    assert wait(lambda: c2.get("/api/propagation")["node"], 150)
    c2.post("/api/propagation/sync")
    assert wait(lambda: any(x["content"] == "kept by a Loom node" for x in c2.messages(b.address)), 90)


def test_rooms_hub_and_clients(net):
    a = net("Alpha", server=True, transport=True, plugins=["rooms"])
    hub = a.http.put("/api/plugins/rooms/settings", json={"host": True, "hub_name": "Test hub", "greeting": "hello all",
                                                                   "announce_every_min": 1}).json()["hub"]
    assert hub and hub["name"] == "Test hub"
    b = net("Bravo", plugins=["rooms"])
    c = net("Charlie", plugins=["rooms"])
    for n in (b, c):
        assert wait(lambda: any(h["hash"] == hub["address"] and h["name"] == "Test hub" for h in n.get("/api/plugins/rooms/hubs")["hubs"]), 120)
        n.post("/api/plugins/rooms/join", {"hub": hub["address"], "room": "#General"})
    # the host's own user joins its own hub (in process)
    a.post("/api/plugins/rooms/join", {"hub": hub["address"], "room": "general"})

    def joined(n):
        return any("general" in x["joined"] for x in n.get("/api/plugins/rooms/status")["connections"])
    assert wait(lambda: joined(a) and joined(b) and joined(c), 90)
    assert wait(lambda: a.get("/api/plugins/rooms/status")["hub"]["rooms"].get("general") == 3, 30)
    b.post("/api/plugins/rooms/say", {"hub": hub["address"], "room": "general", "text": "hi from Bravo"})
    a.post("/api/plugins/rooms/say", {"hub": hub["address"], "room": "general", "text": "waves", "action": True})

    def said(n, text, kind="msg"):
        return any(l["text"] == text and l["kind"] == kind for l in n.get("/api/plugins/rooms/lines", hub=hub["address"], room="general")["lines"])
    assert wait(lambda: said(c, "hi from Bravo") and said(a, "hi from Bravo") and said(b, "waves", "action"), 60)
    line = [l for l in c.get("/api/plugins/rooms/lines", hub=hub["address"], room="general")["lines"] if l["text"] == "hi from Bravo"][0]
    assert line["nick"] == "Bravo" and len(line["src"]) == 32                  # the hub vouches for the sender
    assert b.http.post("/api/plugins/rooms/say", json={"hub": hub["address"], "room": "elsewhere", "text": "x"}).status_code == 400
    b.post("/api/plugins/rooms/say", {"hub": hub["address"], "room": "general", "text": "/kick someone"})
    assert wait(lambda: said(b, "unrecognized command", "error"), 30)
    c.post("/api/plugins/rooms/part", {"hub": hub["address"], "room": "general"})
    assert wait(lambda: said(b, "left", "parted"), 30)
    assert wait(lambda: a.get("/api/plugins/rooms/status")["hub"]["rooms"].get("general") == 2, 30)


def test_network_tools(net):
    a = net("Alpha", server=True, transport=True, plugins=["network_tools"])
    b = net("Bravo")
    assert wait(lambda: a.knows(b))
    st = a.get("/api/plugins/network_tools/status")
    assert st["interfaces"] and st["transport"] is True
    b.post("/api/announce")
    seen = wait(lambda: [x for x in a.get("/api/plugins/network_tools/announces")["announces"] if x["hash"] == b.address], 30)
    assert seen[0]["aspect"] == "lxmf.delivery" and seen[0]["name"] == "Bravo" and seen[0]["hops"] == 1
    p = a.get("/api/plugins/network_tools/path/" + b.address)
    assert p["known"] and p["hops"] == 1
    r = a.post("/api/plugins/network_tools/probe/" + b.address).json()
    assert r["ok"] and r["rtt_ms"] is not None and r["hops"] == 1
    assert a.http.post("/api/plugins/network_tools/probe/" + b.address + "?aspect=nomadnetwork.node").status_code == 400
    assert any(x["hash"] == b.address for x in a.get("/api/plugins/network_tools/paths")["paths"])


def test_page_hosting_with_the_pages_plugin(net):
    a = net("Alpha", server=True, transport=True, plugins=["page_host"])
    b = net("Bravo", plugins=["pages"])
    import base64
    a.http.put("/api/plugins/page_host/pages/news.mu", json={"content": ">News\nAll quiet.\n"}).raise_for_status()
    assert a.http.put("/api/plugins/page_host/pages/../x.mu", json={"content": "x"}).status_code in (400, 404)
    a.post("/api/plugins/page_host/files", {"name": "map.txt", "data_b64": base64.b64encode(b"the map").decode()})
    st = a.http.put("/api/plugins/page_host/settings", json={"name": "Alpha pages", "announce_every_min": 1}).json()
    nodes = wait(lambda: [n for n in b.get("/api/plugins/pages/nodes") if n["hash"] == st["address"]], 120)
    assert nodes[0]["name"] == "Alpha pages"

    def fetch(path, seconds=60):
        n = b.post("/api/plugins/pages/ask", {"node": st["address"], "path": path}).json()["ask"]
        return wait(lambda: b.get("/api/plugins/pages/answer/%d" % n), seconds)
    assert fetch("/page/index.mu")["text"].startswith(">Welcome")
    assert fetch("/page/news.mu")["text"] == ">News\nAll quiet.\n"
    f = fetch("/file/map.txt")["file"]
    assert f["name"] == "map.txt" and b.http.get("/api/files/" + f["id"]).content == b"the map"
    assert not fetch("/page/missing.mu", 100)["ok"]                    # a node does not answer for a page it lacks
    assert a.get("/api/plugins/page_host/status")["served"] == {"pages": 2, "files": 1}


def test_monitoring_and_bots(net):
    a = net("Alpha", server=True, transport=True, plugins=["monitoring", "bots"])
    b = net("Bravo", plugins=["bots"])
    assert wait(lambda: a.knows(b) and b.knows(a))
    text = a.http.get("/api/plugins/monitoring/metrics").text
    assert "loom_paths{node=\"%s\"}" % a.address in text and "loom_interface_up{" in text
    assert a.http.put("/api/plugins/monitoring/settings", json={"influx_url": "ftp://x"}).status_code == 400
    s = a.http.put("/api/plugins/monitoring/settings", json={"influx_url": "http://127.0.0.1:9", "influx_token": "secret"}).json()
    assert s["influx_token_set"] and "influx_token" not in s
    a.http.put("/api/plugins/bots/settings", json={"rules": [{"when": "starts", "match": "hours", "reply": "Open 9 to 5, {name}."}],
                                                  "away": "Away until Monday."}).raise_for_status()
    b.http.put("/api/plugins/bots/settings", json={"away": "Bravo is out."}).raise_for_status()   # two bots: no endless talk
    b.post("/api/messages", {"peer": a.address, "text": "hours please"})
    assert wait(lambda: any(m["content"].startswith("Open 9 to 5, Bravo.") for m in b.messages(a.address)), 60)
    b.post("/api/messages", {"peer": a.address, "text": "ping"})
    assert wait(lambda: any(m["content"].startswith("pong: you are 1 hops") for m in b.messages(a.address)), 60)
    a.post("/api/messages", {"peer": b.address, "text": "hello"})
    assert wait(lambda: any(m["content"].startswith("Bravo is out.") for m in a.messages(b.address)), 60)
    time.sleep(10)
    assert len([m for m in a.messages(b.address) if m["dir"] == "in"]) <= 3        # hours answer, pong, Bravo's away: no more


def test_remote_admin(net, tmp_path):
    import os, subprocess, sys
    a = net("Alpha", server=True, transport=True, plugins=["remote_admin"])
    b = net("Bravo", plugins=["remote_admin"])
    s = a.get("/api/plugins/remote_admin/settings")
    assert s["accept"] is False and s["allowed"] == []                         # off at first
    assert wait(lambda: a.knows(b) and b.knows(a))
    assert a.http.post("/api/plugins/remote_admin/allowed", json={"id": b.address, "level": "limited"}).status_code == 400
    s = a.post("/api/plugins/remote_admin/allowed", {"id": b.address, "level": "limited", "commands": ["echo hello"]}).json()
    b_ident = b.get("/api/plugins/remote_admin/settings")["my_identity"]
    assert s["allowed"][0]["identity"] == b_ident and s["allowed"][0]["name"] == "Bravo"
    # not accepting yet: nothing runs
    r = b.http.post("/api/plugins/remote_admin/run", json={"dest": a.address, "command": "echo hello", "timeout": 10})
    assert r.status_code == 400 or not r.json()["executed"]
    a.http.put("/api/plugins/remote_admin/settings", json={"accept": True})
    r = b.post("/api/plugins/remote_admin/run", {"dest": a.address, "command": "echo hello", "timeout": 10}).json()
    assert r["executed"] and r["exit"] == 0 and r["stdout"] == "hello\n"
    r = b.post("/api/plugins/remote_admin/run", {"dest": a.address, "command": "id", "timeout": 10}).json()
    assert not r["executed"] and "not allowed" in r["stderr"]
    log = a.get("/api/plugins/remote_admin/log")["log"]
    assert log[0]["command"] == "id" and log[0]["ran"] is False and log[1]["ran"] is True
    # the rnx tool that comes with Reticulum, as an administrator
    cfg = tmp_path / "rnx"
    cfg.mkdir()
    (cfg / "config").write_text("[reticulum]\n  enable_transport = No\n  share_instance = No\n[logging]\n  loglevel = 2\n[interfaces]\n"
                                "  [[Hub]]\n    type = TCPClientInterface\n    enabled = yes\n    target_host = 127.0.0.1\n    target_port = %d\n" % net.hub_port)
    rnx = os.path.join(os.path.dirname(sys.executable), "rnx")
    ident = subprocess.run([rnx, "--config", str(cfg), "-p"], capture_output=True, text=True, timeout=60).stdout
    rnx_id = [w.strip("<>") for w in ident.split() if len(w.strip("<>")) == 32][0]
    a.post("/api/plugins/remote_admin/allowed", {"id": rnx_id, "name": "rnx tool", "level": "admin"})
    p = subprocess.run([rnx, "--config", str(cfg), "-w", "60", s["rnx_destination"], "echo from rnx"], capture_output=True, text=True, timeout=180)
    assert "from rnx" in p.stdout, (p.stdout, p.stderr)
    # switched off again: refused
    a.http.put("/api/plugins/remote_admin/settings", json={"accept": False})
    r = b.http.post("/api/plugins/remote_admin/run", json={"dest": a.address, "command": "echo hello", "timeout": 10})
    assert r.status_code == 400 or not r.json()["executed"]


def test_plugin_routes_need_the_token(net):
    a = net("Alpha", server=True, transport=True, plugins=["remote_admin", "network_tools"])
    import httpx
    bare = httpx.Client(base_url=a.http.base_url, timeout=10)
    for path in ("/api/plugins/remote_admin/settings", "/api/plugins/network_tools/status"):
        assert bare.get(path).status_code == 401
        assert a.http.get(path).status_code == 200
    assert bare.post("/api/plugins/remote_admin/run", json={"dest": "ab" * 16, "command": "id"}).status_code == 401
    assert bare.get("/api/plugin-panels/remote_admin").status_code == 200      # the panel page itself holds no data
