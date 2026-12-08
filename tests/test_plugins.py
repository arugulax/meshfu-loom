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
