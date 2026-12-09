"""Loom's HTTP API and live events, and its own small page.

Every route under /api needs the token (Authorization: Bearer <token>). Live events: a WebSocket at /api/events;
the first thing a client sends is {"token": "<token>"}; then it receives {"ev": name, "data": ...} objects.

Changes that Reticulum only reads at start (interfaces, routing for others, the public network, plugins) are saved at
once and take effect with POST /api/restart; /api/status says when one is waiting."""
import asyncio, base64, copy, hmac, json, os, sys, threading, time

from fastapi import Depends, FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect, WebSocketException
from starlette.requests import HTTPConnection
from fastapi.responses import FileResponse, JSONResponse, Response
from pydantic import BaseModel

from . import VERSION, interfaces as ifs, rnode
from .engine import LoomError
from .settings import hide_secrets

HERE = os.path.dirname(os.path.abspath(__file__))
RESTART_KEYS = ("interfaces", "transport", "public", "plugins", "loglevel", "active_identity", "allow_pipe_interface")


class Hub:
    """Fans engine events (from any thread) out to WebSocket clients."""
    def __init__(self):
        self.loop, self.queues = None, set()

    def emit(self, ev, data=None):
        if self.loop is None:
            return
        msg = {"ev": ev, "data": data, "t": time.time()}
        for q in list(self.queues):
            try:
                self.loop.call_soon_threadsafe(_put, q, msg)
            except RuntimeError:
                pass


def _put(q, msg):
    if q.qsize() < 1000:
        q.put_nowait(msg)


class Send(BaseModel):
    peer: str
    text: str = ""
    title: str = ""
    reply_to: str | None = None
    reaction: dict | None = None
    files: list[dict] | None = None
    image: dict | None = None
    method: str | None = None
    force: bool = False


def create_app(engine, hub, token, plugins, restart):
    app = FastAPI(title="MeshFu Loom", version=VERSION, docs_url=None, redoc_url=None, openapi_url="/api/openapi.json")
    s = engine.settings
    started = {k: copy.deepcopy(s[k]) for k in RESTART_KEYS}

    @app.on_event("startup")
    async def _loop():
        hub.loop = asyncio.get_running_loop()

    @app.exception_handler(LoomError)
    async def _loom_error(request, e):
        return JSONResponse({"detail": str(e), "code": e.code}, status_code=e.status)

    @app.exception_handler(ifs.InterfaceError)
    async def _iface_error(request, e):
        return JSONResponse({"detail": str(e), "code": "interface"}, status_code=400)

    @app.exception_handler(rnode.RNodeError)
    async def _rnode_error(request, e):
        return JSONResponse({"detail": str(e), "code": "rnode"}, status_code=400)

    def auth(request: Request):
        got = request.headers.get("authorization", "")
        if not (got.startswith("Bearer ") and hmac.compare_digest(got[7:].strip(), token)):
            raise HTTPException(401, "Sign in with this node's token.")

    A = [Depends(auth)]

    def plugin_auth(conn: HTTPConnection):
        """Plugins' own routes: the token as for the rest of the API. A WebSocket from a browser cannot carry the
        header, so there the token may come as ?token= instead."""
        got = conn.headers.get("authorization", "")
        given = got[7:].strip() if got.startswith("Bearer ") else ""
        if not given and conn.scope.get("type") == "websocket":
            given = conn.query_params.get("token", "")
        if not (given and hmac.compare_digest(given, token)):
            if conn.scope.get("type") == "websocket":
                raise WebSocketException(code=4401, reason="Sign in with this node's token.")
            raise HTTPException(401, "Sign in with this node's token.")

    app.state.plugin_dependencies = [Depends(plugin_auth)]

    def pending():
        return [k for k in RESTART_KEYS if s[k] != started[k]]

    def busy_ports():
        return [i["port"] for i in s["interfaces"] if i["type"] in ("RNodeInterface", "KISSInterface", "AX25KISSInterface", "SerialInterface")
                and i.get("enabled", True) and "port" in i]

    # ---- the page --------------------------------------------------------------------------------------------
    @app.get("/", include_in_schema=False)
    def page():
        return FileResponse(os.path.join(HERE, "web", "index.html"), headers={"Cache-Control": "no-store"})

    @app.get("/api/hello")
    def hello():
        """Who answers here (no token needed): name of the program and its version."""
        return {"program": "meshfu-loom", "version": VERSION}

    # ---- status and settings ---------------------------------------------------------------------------------
    @app.get("/api/status", dependencies=A)
    def status():
        """The node: its address and name, interfaces with their state and traffic, propagation, changes waiting for a restart."""
        return dict(engine.status(), version=VERSION, pending_restart=pending(), plugins=plugins.available(),
                    first_run_notice=bool(s["public"] and not s["public_notice_seen"]))

    @app.get("/api/settings", dependencies=A)
    def get_settings():
        """All settings, without secrets."""
        return s.public_view()

    @app.put("/api/settings", dependencies=A)
    def put_settings(body: dict):
        """Change settings: name, transport, public, announce_every_min, loglevel, public_notice_seen, allow_pipe_interface."""
        allowed = {"name", "transport", "public", "announce_every_min", "loglevel", "public_notice_seen", "allow_pipe_interface"}
        bad = set(body) - allowed
        if bad:
            raise LoomError("These cannot be set here: %s." % ", ".join(sorted(bad)))
        if "name" in body:
            engine.set_name(body.pop("name"))
        ch = {}
        for k in ("transport", "public", "public_notice_seen", "allow_pipe_interface"):
            if k in body:
                ch[k] = bool(body[k])
        if "announce_every_min" in body:
            ch["announce_every_min"] = max(0, min(int(body["announce_every_min"]), 24 * 60))
        if "loglevel" in body:
            ch["loglevel"] = max(0, min(int(body["loglevel"]), 7))
        if ch:
            s.update(**ch)
        return dict(s.public_view(), pending_restart=pending())

    @app.post("/api/restart", dependencies=A)
    def do_restart():
        """Restart Loom so that interfaces and other start-time settings take effect."""
        threading.Timer(0.5, restart).start()
        return {"restarting": True}

    # ---- interfaces ------------------------------------------------------------------------------------------
    @app.get("/api/interfaces", dependencies=A)
    def list_interfaces():
        """Interfaces set up (passphrases hidden), each with its live state when Reticulum has it."""
        live = engine.interface_status()
        out = []
        for i in s.public_view()["interfaces"]:
            mine = [x for x in live if x["name"] == i["name"]]
            kids = [x for x in live if x.get("child_of") == i["name"]]
            i["live"] = dict(mine[0], clients=len(kids)) if mine else None
            out.append(i)
        return {"interfaces": out, "pending_restart": pending()}

    @app.get("/api/interfaces/types", dependencies=A)
    def interface_types():
        """The interface types Loom can set up, with their fields, and the radio regions LoRa settings are checked against."""
        return ifs.describe_types(s["allow_pipe_interface"])

    @app.get("/api/interfaces/presets", dependencies=A)
    def presets():
        """Ready-made interfaces for common cases."""
        return ifs.PRESETS

    @app.post("/api/interfaces", dependencies=A)
    def add_interface(body: dict):
        """Add an interface (it starts with the next restart)."""
        new = ifs.validate(body, s["interfaces"], allow_pipe=s["allow_pipe_interface"])
        s.update(interfaces=s["interfaces"] + [new])
        return {"interface": hide_secrets(new), "pending_restart": pending()}

    @app.put("/api/interfaces/{name}", dependencies=A)
    def edit_interface(name: str, body: dict):
        """Change an interface. A passphrase left out keeps the one set."""
        cur = [i for i in s["interfaces"] if i["name"] == name]
        if not cur:
            raise LoomError("No interface called %s." % name, status=404)
        body = dict(body, origin=body.get("origin", cur[0].get("origin", "user")))
        new = ifs.validate(body, s["interfaces"], old_name=name, allow_pipe=s["allow_pipe_interface"])
        s.update(interfaces=[new if i["name"] == name else i for i in s["interfaces"]])
        return {"ok": True, "pending_restart": pending()}

    @app.delete("/api/interfaces/{name}", dependencies=A)
    def delete_interface(name: str):
        """Remove an interface."""
        if not any(i["name"] == name for i in s["interfaces"]):
            raise LoomError("No interface called %s." % name, status=404)
        s.update(interfaces=[i for i in s["interfaces"] if i["name"] != name])
        return {"ok": True, "pending_restart": pending()}

    @app.get("/api/hubs", dependencies=A)
    def hubs(test: bool = False):
        """Community hubs for the public network; with ?test=1, the ones that answer, fastest first."""
        from .engine import pick_hubs
        h = ifs.hubs()
        return {"hubs": pick_hubs(h, want=len(h)) if test else h}

    @app.get("/api/ports", dependencies=A)
    def serial_ports():
        """Serial ports on this computer (for RNodes, TNCs and serial links)."""
        return {"ports": rnode.ports(), "in_use": busy_ports()}

    # ---- RNode provisioning ----------------------------------------------------------------------------------
    @app.post("/api/rnode/info", dependencies=A)
    def rnode_info(body: dict):
        """Read what an RNode is and how it is set up."""
        return rnode.info(body.get("port"), busy_ports())

    @app.post("/api/rnode/provision", dependencies=A)
    def rnode_provision(body: dict):
        """Set an RNode up (mode, radio values for TNC mode, Bluetooth, display). Never writes firmware.
        With "add_interface": {name, region, frequency, ...}, an interface for the board is added too."""
        port = body.get("port")
        add = body.get("add_interface")
        new = None
        if add:
            new = ifs.validate(dict(add, type="RNodeInterface", port=port), s["interfaces"])
        out = rnode.provision(port, body, busy_ports(), record_dir=engine.dir) if any(
            body.get(k) not in (None, "") for k in ("mode", "bluetooth", "display_intensity", "display_timeout", "display_rotation",
                                                     "led_intensity", "interference_avoidance")) else {"port": port, "done": []}
        if new:
            s.update(interfaces=s["interfaces"] + [new])
            out["interface"] = new["name"]
        out["pending_restart"] = pending()
        return out

    @app.get("/api/rnode/records", dependencies=A)
    def rnode_records():
        """Settings applied to boards before, by port, to put them back."""
        return rnode.records(engine.dir)

    # ---- identity --------------------------------------------------------------------------------------------
    @app.get("/api/identity", dependencies=A)
    def identity():
        """This node's LXMF address, identity and name."""
        return engine.me()

    @app.post("/api/announce", dependencies=A)
    def announce():
        """Announce this node's address now."""
        engine.announce()
        return {"announced": True}

    @app.get("/api/identities", dependencies=A)
    def identities():
        """Identities kept here; one is in use."""
        return {"identities": engine.identities()}

    @app.post("/api/identities", dependencies=A)
    def add_identity(body: dict):
        """Make a new identity, or import one: {"key": base32 or hex private key}."""
        return engine.new_identity(body.get("key"))

    @app.post("/api/identities/{h}/export", dependencies=A)
    def export_identity(h: str, body: dict):
        """The private key of an identity, as base32 (Sideband's format). Needs {"confirm": "EXPORT"}."""
        if body.get("confirm") != "EXPORT":
            raise LoomError('Anyone with this key can read this identity\'s messages and speak as it. Confirm with "EXPORT".')
        return engine.export_identity(h)

    @app.post("/api/identities/{h}/use", dependencies=A)
    def use_identity(h: str):
        """Use another identity from the next restart."""
        if not any(i["identity"] == h for i in engine.identities()):
            raise LoomError("No such identity.", status=404)
        s.update(active_identity=h)
        return {"pending_restart": pending()}

    @app.delete("/api/identities/{h}", dependencies=A)
    def forget_identity(h: str):
        """Remove an identity that is not in use."""
        engine.forget_identity(h)
        return {"ok": True}

    # ---- peers and messages ----------------------------------------------------------------------------------
    @app.get("/api/peers", dependencies=A)
    def peers(q: str | None = None, favorites: bool = False):
        """LXMF peers heard or added, favorites first, then the latest heard; ?q= searches names and addresses,
        ?favorites=1 lists favorites only. Each says its hops, interface, last heard, stamp cost and whether a ticket is held."""
        return {"peers": engine.peers_view(q, favorites)}

    @app.post("/api/peers", dependencies=A)
    def add_peer(body: dict):
        """Add a peer by hand: {"uri": "lxma://address:key" (an address card), an lxmf:// link or an address, "name"}."""
        return engine.add_contact(body.get("uri") or body.get("address"), body.get("name"))

    @app.put("/api/peers/{h}", dependencies=A)
    def edit_peer(h: str, body: dict):
        """Mark or unmark a favorite: {"favorite": true}; this person's location setting: {"location": null (the
        default), 0 (never) or Meshtastic's precision bits}."""
        row = None
        if "location" in body:
            row = engine.set_person_share(h, body["location"])
        if "favorite" in body:
            row = engine.set_favorite(h, bool(body["favorite"]))
        if row is None:
            raise LoomError("Send favorite or location.")
        return row

    @app.delete("/api/peers/{h}", dependencies=A)
    def forget_peer(h: str):
        """Forget a peer (it comes back when heard again; messages are kept)."""
        engine.forget_peer(h)
        return {"ok": True}

    @app.get("/api/blocked", dependencies=A)
    def blocked():
        """People blocked."""
        return {"blocked": engine.blocked()}

    @app.post("/api/blocked", dependencies=A)
    def block(body: dict):
        """Block a person: {"address", "reason"}. Their messages, announces and paths are dropped."""
        return engine.block(body.get("address"), body.get("reason"))

    @app.delete("/api/blocked/{address}", dependencies=A)
    def unblock(address: str):
        """Unblock a person."""
        return engine.unblock(address)

    @app.get("/api/identity/card", dependencies=A)
    def card():
        """This node's address card (lxma://address:key) as text and as a QR code (SVG), to share with others."""
        return engine.card()

    @app.get("/api/stamps", dependencies=A)
    def stamps():
        """The proof of work asked of unknown senders."""
        return engine.stamps()

    @app.put("/api/stamps", dependencies=A)
    def set_stamps(body: dict):
        """Set the proof of work asked of unknown senders: {"cost": 0, 8, 12, 16 or 20}. Announced at once."""
        return engine.set_stamp_cost(body.get("cost"))

    @app.post("/api/paper", dependencies=A)
    def paper(body: dict):
        """A paper message: {"peer", "text", "title"} gives an encrypted lxm:// link and its QR code (SVG)."""
        return engine.paper(body.get("peer"), body.get("text"), body.get("title"))

    @app.get("/api/location", dependencies=A)
    def get_location():
        """This node's location, and whose requests for it are answered."""
        return engine.location()

    @app.put("/api/location", dependencies=A)
    def put_location(body: dict):
        """{"location": {lat, lon, alt, speed, bearing, accuracy} or null, "answer": nobody|favorites|anyone,
        "with_messages": bool}. Shared in Sideband's telemetry format."""
        return engine.set_location(body)

    @app.get("/api/positions", dependencies=A)
    def positions():
        """People's latest positions, from the telemetry they sent (Sideband's format)."""
        return {"positions": engine.positions()}

    @app.get("/api/positions/{address}/track", dependencies=A)
    def track(address: str):
        """A person's recent positions, oldest first (for a trail on the map)."""
        return {"track": engine.store.track(engine._address(address))}

    @app.post("/api/telemetry/request", dependencies=A)
    def telemetry_request(body: dict):
        """Ask a peer for its location: {"peer"}."""
        return engine.request_telemetry(body.get("peer"))

    @app.post("/api/telemetry/send", dependencies=A)
    def telemetry_send(body: dict):
        """Send this node's location to a peer now: {"peer"}."""
        return engine.send_telemetry(body.get("peer"))

    @app.get("/api/groups", dependencies=A)
    def groups():
        """Groups: people messaged together, shown as one conversation."""
        return {"groups": engine.store.groups()}

    @app.post("/api/groups", dependencies=A)
    def new_group(body: dict):
        """Make a group: {"name", "members": [addresses]}."""
        return engine.create_group(body.get("name"), body.get("members"))

    @app.put("/api/groups/{gid}", dependencies=A)
    def edit_group(gid: str, body: dict):
        """Rename a group, change its members, or its location setting: {"location": 0 (off) or precision bits}."""
        g = engine.edit_group(gid, body.get("name"), body.get("members"))
        if "location" in body:
            g = engine.set_group_share(gid, body["location"])
        return g

    @app.delete("/api/groups/{gid}", dependencies=A)
    def delete_group(gid: str):
        """Forget a group (its messages are kept)."""
        engine._group(gid)
        engine.store.delete_group(gid)
        return {"ok": True}

    @app.get("/api/groups/{gid}/messages", dependencies=A)
    def group_messages(gid: str, limit: int = 200):
        """A group's messages; one sent to everyone shows once, with how far it got to each member."""
        return {"messages": engine.group_view(gid, limit)}

    @app.post("/api/groups/{gid}/messages", dependencies=A)
    def group_send(gid: str, body: dict):
        """Send to everyone in a group: {"text", "files", "image", "reply_to"}."""
        return engine.send_group(gid, body.get("text") or "", body.get("files"), body.get("image"), body.get("reply_to"))

    @app.post("/api/paper/read", dependencies=A)
    def read_paper(body: dict):
        """Take in a paper message: {"uri": "lxm://..."}."""
        return engine.read_paper(body.get("uri"))

    @app.get("/api/conversations", dependencies=A)
    def conversations():
        """One line per peer messages were exchanged with."""
        return {"conversations": engine.store.conversations()}

    @app.get("/api/outbound", dependencies=A)
    def outbound():
        """LXMF's outbound queue, for finding out why a message waits (read only)."""
        return engine.outbound_queue()

    @app.get("/api/messages", dependencies=A)
    def messages(peer: str | None = None, before: float | None = None, limit: int = 100):
        """Messages, oldest first, optionally with one peer and before a time."""
        return {"messages": engine.store.messages(peer, before, limit)}

    @app.post("/api/messages", dependencies=A)
    def send(body: Send):
        """Send a message: text, reply_to, reaction {to, emoji}, files [{name, data_b64}], image {type, data_b64}.
        Answers 409 with code "slow_link" when a large message would go over a slow radio path; send again with force."""
        return engine.send(body.peer, body.text, body.title, body.reply_to, body.reaction, body.files, body.image, body.method, body.force)

    @app.post("/api/messages/{h}/resend", dependencies=A)
    def resend(h: str):
        """Try a failed or waiting message again."""
        return engine.resend(h)

    @app.post("/api/conversations/{peer}/read", dependencies=A)
    def mark_read(peer: str):
        """Mark a conversation as read."""
        engine.store.mark_read(peer)
        return {"ok": True}

    @app.get("/api/files", dependencies=A)
    def list_files():
        """Every file kept: received, sent, and downloaded from pages, newest first."""
        return {"files": engine.files()}

    @app.delete("/api/files/{fid}", dependencies=A)
    def forget_file(fid: str):
        """Remove a kept file."""
        os.remove(engine.file_path(fid)[0])
        return {"ok": True}

    @app.get("/api/files/{fid}", dependencies=A)
    def file(fid: str):
        """A file received or sent."""
        path, name = engine.file_path(fid)
        return FileResponse(path, filename=name)

    # ---- propagation -----------------------------------------------------------------------------------------
    @app.get("/api/propagation", dependencies=A)
    def propagation():
        """The propagation node in use, the ones heard, and the last collection."""
        return engine.propagation()

    @app.put("/api/propagation", dependencies=A)
    def set_propagation(body: dict):
        """Choose a propagation node ({"node": address or ""}), and set auto, fallback and sync_every_min."""
        return engine.set_propagation(body.get("node"), body.get("auto"), body.get("fallback"), body.get("sync_every_min"))

    @app.post("/api/propagation/sync", dependencies=A)
    def sync():
        """Collect messages waiting on the propagation node now."""
        return engine.sync()

    # ---- plugins ---------------------------------------------------------------------------------------------
    @app.get("/api/plugin-panels/{pid}", include_in_schema=False)
    def plugin_panel(pid: str):
        """A plugin's panel (a page without data: what it shows comes from the plugin's API, signed in as Loom's page is)."""
        path = plugins.panel_path(pid) if pid in plugins.loaded else None
        if not path:
            raise LoomError("No panel.", status=404)
        return FileResponse(path, headers={"Cache-Control": "no-store"})

    @app.get("/api/plugins", dependencies=A)
    def list_plugins():
        """Plugins installed, and which are on."""
        return {"plugins": plugins.available(), "pending_restart": pending()}

    @app.put("/api/plugins/{pid}", dependencies=A)
    def switch_plugin(pid: str, body: dict):
        """Switch a plugin on or off (from the next restart). Switching on: {"enabled": true, "optional": [permissions]}; it gets
        the permissions it requires and the optional ones listed."""
        if not any(p["id"] == pid for p in plugins.available()):
            raise LoomError("No such plugin.", status=404)
        on = [p for p in s["plugins"] if p != pid] + ([pid] if body.get("enabled") else [])
        if body.get("enabled"):                          # it gets what it requires, and the optional permissions chosen
            plugins.allow(pid, body.get("optional") or [])
        s.update(plugins=on)
        return {"plugins": plugins.available(), "pending_restart": pending()}

    # ---- live events -----------------------------------------------------------------------------------------
    @app.websocket("/api/events")
    async def events(ws: WebSocket):
        await ws.accept()
        try:
            first = json.loads(await asyncio.wait_for(ws.receive_text(), 10))
            if not hmac.compare_digest(str(first.get("token", "")), token):
                await ws.close(code=4401)
                return
        except Exception:
            await ws.close(code=4400)
            return
        q = asyncio.Queue()
        hub.queues.add(q)
        try:
            await ws.send_json({"ev": "hello", "data": {"version": VERSION, "me": engine.me()}, "t": time.time()})
            while True:
                await ws.send_json(await q.get())
        except (WebSocketDisconnect, RuntimeError):
            pass
        finally:
            hub.queues.discard(q)

    return app
