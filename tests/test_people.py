"""People features on real nodes: address cards, favorites, blocking, stamps and tickets, paper messages; and the
path-speed check that finds a slow radio hop behind a fast first hop."""
import time, types

from test_network import Node, net, wait   # noqa: F401  (net is a fixture)

from meshfu_loom.people import People


def test_card_contacts_and_favorites(net):
    a = net("Alpha", server=True, transport=True)
    b = net("Bravo")
    assert wait(lambda: b.knows(a) and a.knows(b))
    card = a.get("/api/identity/card")
    assert card["uri"].startswith("lxma://" + a.address + ":") and card["svg"].lstrip().startswith("<")
    # a card for someone never heard: its key comes with it, so messages need not wait
    other = b.post("/api/identities", {}).json()
    b.http.delete("/api/identities/%s" % other["identity"])
    bad = b.http.post("/api/peers", json={"uri": card["uri"].replace(a.address, other["address"])})
    assert bad.status_code == 400 and "does not belong" in bad.json()["detail"]
    added = b.post("/api/peers", {"uri": card["uri"], "name": "Alpha base"}).json()
    assert added["favorite"] == 1
    peers = b.get("/api/peers")["peers"]
    assert peers[0]["hash"] == a.address and peers[0]["key_known"] and peers[0]["path"]
    assert b.get("/api/peers", favorites=True)["peers"][0]["hash"] == a.address
    assert b.http.put("/api/peers/" + a.address, json={"favorite": False}).json()["favorite"] == 0
    assert b.http.post("/api/peers", json={"uri": "lxmf://" + b.address}).status_code == 400          # own address
    assert b.http.post("/api/peers", json={"uri": "nonsense"}).status_code == 400


def test_blocking(net):
    net("Alpha", server=True, transport=True)
    b, c = net("Bravo"), net("Charlie")
    assert wait(lambda: b.knows(c) and c.knows(b), 40)
    b.post("/api/blocked", {"address": c.address, "reason": "test"})
    assert [x["address"] for x in b.get("/api/blocked")["blocked"]] == [c.address]
    assert not b.knows(c)                                                    # hidden from the peers list
    assert b.http.post("/api/messages", json={"peer": c.address, "text": "x"}).status_code == 400
    c.post("/api/messages", {"peer": b.address, "text": "can you hear me?"})
    time.sleep(12)
    assert not b.messages(c.address)                                          # dropped
    assert b.http.delete("/api/blocked/" + c.address).json()["ok"]
    c.post("/api/announce")
    assert wait(lambda: b.knows(c), 40)
    c.post("/api/messages", {"peer": b.address, "text": "and now?"})
    assert wait(lambda: any(m["content"] == "and now?" for m in b.messages(c.address)), 60)


def test_stamps_and_tickets(net):
    a = net("Alpha", server=True, transport=True)
    b = net("Bravo")
    assert wait(lambda: b.knows(a) and a.knows(b))
    assert b.http.put("/api/stamps", json={"cost": 7}).status_code == 400
    assert b.http.put("/api/stamps", json={"cost": 8}).json()["enforced"]
    assert wait(lambda: [p for p in a.get("/api/peers")["peers"] if p["hash"] == b.address][0]["stamp_cost"] == 8, 30)
    a.post("/api/messages", {"peer": b.address, "text": "stamped"})
    got = wait(lambda: [m for m in b.messages(a.address) if m["content"] == "stamped"], 60)
    assert got and got[0]["extra"]["stamp_valid"] is True
    # Bravo asks for stamps, so what it sends carries a ticket: Alpha may answer without one
    b.post("/api/messages", {"peer": a.address, "text": "here is a ticket"})
    assert wait(lambda: [p for p in a.get("/api/peers")["peers"] if p["hash"] == b.address][0]["ticket"], 60)


def test_paper_messages(net):
    a = net("Alpha", server=True, transport=True)
    b = net("Bravo")
    assert wait(lambda: b.knows(a) and a.knows(b))
    p = a.post("/api/paper", {"peer": b.address, "text": "meet at the bridge", "title": "plan"}).json()
    assert p["uri"].startswith("lxm://") and p["message"]["state"] == "paper" and "<svg" in p["svg"]
    assert a.post("/api/paper/read", {"uri": p["uri"]}).json()["result"] == "not_for_us"
    assert b.post("/api/paper/read", {"uri": p["uri"]}).json()["result"] == "delivered"
    assert wait(lambda: any(m["content"] == "meet at the bridge" for m in b.messages(a.address)))
    assert b.post("/api/paper/read", {"uri": p["uri"]}).json()["result"] == "duplicate"
    assert a.http.post("/api/paper", json={"peer": b.address, "text": "x" * 4000}).status_code == 400
    assert b.http.post("/api/paper/read", json={"uri": "http://x"}).status_code == 400


def test_path_rate_finds_the_slow_hop():
    """A fast first hop (TCP to a RadioHead) followed by LoRa: the measured link speed wins."""
    class FakeLink:
        def __init__(self, rate): self.rate = rate
        def get_establishment_rate(self): return self.rate

    dest = bytes(16)
    transport = types.SimpleNamespace(has_path=lambda d: True, next_hop_interface_bitrate=lambda d: 10_000_000,
                                      hops_to=lambda d: 3)
    p = People()
    p.RNS = types.SimpleNamespace(Transport=transport)
    p.router = types.SimpleNamespace(direct_links={dest: FakeLink(2_400)})
    assert p.path_rate(dest) == 2_400
    p.router.direct_links = {}
    p._probe_rate = lambda d: 1_200
    assert p.path_rate(dest) == 1_200
    transport.hops_to = lambda d: 1                    # one hop: the interface's own speed is the path's
    assert p.path_rate(dest) == 10_000_000
    transport.has_path = lambda d: False
    assert p.path_rate(dest) is None
