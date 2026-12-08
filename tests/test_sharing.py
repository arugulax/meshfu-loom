"""Location and telemetry in Sideband's format, and groups, on real nodes."""
import time

from test_network import net, wait   # noqa: F401  (net is a fixture)

from meshfu_loom import telemetry as tm


def test_telemetry_format_round_trip():
    packed = tm.pack(location={"lat": 44.2, "lon": -72.5, "alt": 300.5, "speed": 1.25, "bearing": 90, "accuracy": 4.5, "t": 1700000000},
                     battery={"percent": 80, "charging": True})
    t = tm.unpack(packed)
    loc = t["location"]
    assert abs(loc["lat"] - 44.2) < 1e-6 and abs(loc["lon"] + 72.5) < 1e-6 and loc["alt"] == 300.5 and loc["speed"] == 1.25
    assert loc["bearing"] == 90 and loc["accuracy"] == 4.5 and loc["t"] == 1700000000 and t["battery"]["percent"] == 80
    assert tm.unpack(b"\xc1") is None and tm.unpack(tm.pack(location={"lat": 0, "lon": 0})).get("location") is None
    assert tm.is_request({9: [{1: 0}]}, 9) and tm.is_request({1: [{1: 1700000000}]}, 9) and not tm.is_request({1: [b"packed lxm"]}, 9)
    entries = tm.stream_entries([[bytes(16), 1, packed, None], ["bad"], [bytes(3), 1, packed]])
    assert len(entries) == 1 and entries[0][0] == "00" * 16


def test_location_requests_and_positions(net):
    a = net("Alpha", server=True, transport=True)
    b, c = net("Bravo"), net("Charlie")
    assert wait(lambda: a.knows(b) and a.knows(c) and b.knows(a) and c.knows(a), 40)
    assert a.http.put("/api/location", json={"location": {"lat": 95, "lon": 0}}).status_code == 400
    a.http.put("/api/location", json={"location": {"lat": 44.26, "lon": -72.58, "alt": 250}}).raise_for_status()
    a.http.put("/api/peers/" + b.address, json={"favorite": True}).raise_for_status()     # answers favourites only
    assert a.get("/api/location")["share"] is False                     # the switch starts off: nothing is answered
    assert a.http.post("/api/telemetry/send", json={"peer": b.address}).status_code == 400
    b.post("/api/telemetry/request", {"peer": a.address})
    time.sleep(8)
    assert not b.get("/api/positions")["positions"]
    a.http.put("/api/location", json={"share": True}).raise_for_status()
    b.post("/api/telemetry/request", {"peer": a.address})
    c.post("/api/telemetry/request", {"peer": a.address})
    pos = wait(lambda: [p for p in b.get("/api/positions")["positions"] if p["address"] == a.address], 60)
    assert pos and abs(pos[0]["lat"] - 44.26) < 1e-6 and pos[0]["alt"] == 250 and pos[0]["name"] == "Alpha"
    time.sleep(8)
    assert not c.get("/api/positions")["positions"]                     # Charlie is not a favourite
    # Bravo's own setting: within 3 km (Meshtastic's 13 bits), then never
    a.http.put("/api/peers/" + b.address, json={"location": 13}).raise_for_status()
    b.post("/api/telemetry/request", {"peer": a.address})
    def blurred():
        p = [p for p in b.get("/api/positions")["positions"] if p["address"] == a.address]
        return p and abs(p[0]["lat"] - 44.26) > 1e-5 and abs(p[0]["lat"] - 44.26) < 0.03
    assert wait(blurred, 60)
    a.http.put("/api/peers/" + b.address, json={"location": 0}).raise_for_status()
    assert a.http.post("/api/telemetry/send", json={"peer": b.address}).status_code == 400
    a.http.put("/api/peers/" + b.address, json={"location": None}).raise_for_status()
    for n in (a, b, c):                                                  # requests and answers are not conversations
        assert not n.get("/api/conversations")["conversations"]
    # sent along with a message
    a.http.put("/api/location", json={"location": {"lat": 44.3, "lon": -72.6}, "with_messages": True}).raise_for_status()
    a.http.put("/api/peers/" + c.address, json={"location": 32}).raise_for_status()     # not a favourite: needs a setting of their own
    a.post("/api/messages", {"peer": c.address, "text": "here I am"})
    assert wait(lambda: any(m["content"] == "here I am" for m in c.messages(a.address)), 60)
    assert wait(lambda: [p for p in c.get("/api/positions")["positions"] if abs(p["lat"] - 44.3) < 1e-6], 10)
    assert len(b.get("/api/positions/%s/track" % a.address)["track"]) == 2         # exact, then within 3 km


def test_groups(net):
    a = net("Alpha", server=True, transport=True)
    b, c = net("Bravo"), net("Charlie")
    assert wait(lambda: all(x.knows(y) for x in (a, b, c) for y in (a, b, c) if x is not y), 60)
    assert a.http.post("/api/groups", json={"name": "Team", "members": []}).status_code == 400
    g = a.post("/api/groups", {"name": "Team", "members": [b.address, c.address]}).json()
    r = a.post("/api/groups/%s/messages" % g["id"], {"text": "team meeting at noon"}).json()
    assert r["sent"] == 2
    for n in (b, c):
        got = wait(lambda: [x for x in n.get("/api/groups")["groups"] if x["id"] == g["id"]], 60)
        assert got[0]["name"] == "Team" and a.address in got[0]["members"]
        assert wait(lambda: any(m["content"] == "team meeting at noon" for m in n.get("/api/groups/%s/messages" % g["id"])["messages"]), 30)
        assert not n.messages(a.address)                                  # not in the direct conversation
    view = wait(lambda: (lambda v: v if v and len(v[0]["deliveries"]) == 2 and set(v[0]["deliveries"].values()) == {"delivered"} else None)(
        a.get("/api/groups/%s/messages" % g["id"])["messages"]), 60)
    assert len(view) == 1                                                  # sent twice, shown once
    b.post("/api/groups/%s/messages" % g["id"], {"text": "ok from Bravo"})   # an answer reaches everyone in the group
    for n in (a, c):
        assert wait(lambda: any(m["content"] == "ok from Bravo" for m in n.get("/api/groups/%s/messages" % g["id"])["messages"]), 60)
