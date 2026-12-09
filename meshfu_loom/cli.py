"""meshfu-loom: run a Reticulum node with LXMF messaging and its API.

    meshfu-loom serve --data DIR [--host 127.0.0.1] [--port 8740] [--token T] [--init JSON] [--cert F --key F]
    meshfu-loom token --data DIR          print the API token (made on first run)
    meshfu-loom ports                     serial ports, for RNodes and TNCs
    meshfu-loom rnode-info PORT           what an RNode is and how it is set up

On first start with no settings, --init can give starting settings as JSON (the program that starts Loom uses this,
for example {"public": false, "interfaces": [...]})."""
import argparse, json, os, sys


def serve(a):
    from . import VERSION, interfaces as ifs
    from .api import Hub, create_app
    from .engine import Engine
    from .plugin_host import PluginHost
    from .settings import Settings, api_token
    from .store import Store
    os.makedirs(a.data, mode=0o700, exist_ok=True)
    settings = Settings(a.data)
    if settings.first_run:
        init = json.loads(a.init) if a.init else {}
        if a.init_file:                      # private starting settings (may carry an identity key): read once, then removed
            with open(a.init_file, encoding="utf-8") as fh:
                init.update(json.load(fh))
            os.remove(a.init_file)
        key = init.pop("identity_key", None)
        if key:
            init["active_identity"] = _import_identity(a.data, key)
        checked = []
        for i in init.pop("interfaces", []) or []:
            checked.append(ifs.validate(i, checked))
        settings.values.update({k: v for k, v in init.items() if k in settings.values})
        settings.values["interfaces"] = checked
        settings.save()
    token = api_token(a.data, a.token or os.environ.get("LOOM_TOKEN"))
    store = Store(os.path.join(a.data, "loom.db"))
    hub = Hub()
    engine = Engine(a.data, settings, store, hub.emit)
    engine.start()
    plugins = PluginHost(engine)
    engine.plugins = plugins

    def restart():
        plugins.stop()
        engine.stop()
        sys.stdout.flush()
        os.execv(sys.executable, [sys.executable, "-m", "meshfu_loom"] + sys.argv[1:])

    parent = os.environ.get("MESHFU_PARENT_PID", "")
    if parent.isdigit():                         # run by MeshFu: when MeshFu is gone, so is this node (also after a restart in place)
        import threading as _th

        def watch(pid=int(parent)):
            import time as _t
            while True:
                _t.sleep(2)
                if os.getppid() != pid:
                    try:
                        plugins.stop()
                        engine.stop()
                    finally:
                        os._exit(0)
        _th.Thread(target=watch, daemon=True, name="loom-parent").start()

    app = create_app(engine, hub, token, plugins, restart)
    plugins.load(app)
    scheme = "https" if a.cert else "http"
    ready = "LOOM READY " + json.dumps({"version": VERSION, "address": engine.address, "url": "%s://%s:%d/" % (scheme, a.host, a.port),
                                         "notes": engine.notes})

    @app.on_event("startup")
    async def _ready():                    # said once the API answers, so whoever started Loom can talk to it at once
        print(ready, flush=True)
    if not a.token and not os.environ.get("LOOM_TOKEN"):
        print("MeshFu Loom %s at %s://%s:%d/  token: %s" % (VERSION, scheme, a.host, a.port, os.path.join(a.data, "api.token")), file=sys.stderr)
    import uvicorn
    # an open WebSocket (MeshFu's events, a call's sound) must not hold a stop or a restart up: 5 s, then go
    uvicorn.run(app, host=a.host, port=a.port, log_level="warning", access_log=False,
                ssl_certfile=a.cert, ssl_keyfile=a.key, timeout_graceful_shutdown=5)


def _import_identity(data, key_hex):
    """Keep an identity given as its private key (hex) and return its hash."""
    from RNS import Identity
    ident = Identity.from_bytes(bytes.fromhex(key_hex))
    folder = os.path.join(data, "identities")
    os.makedirs(folder, mode=0o700, exist_ok=True)
    fd = os.open(os.path.join(folder, ident.hash.hex()), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "wb") as fh:
        fh.write(ident.get_private_key())
    return ident.hash.hex()


def main(argv=None):
    p = argparse.ArgumentParser(prog="meshfu-loom", description="MeshFu Loom: a Reticulum node with LXMF messaging and an HTTP API.")
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("serve", help="run the node")
    s.add_argument("--data", default=os.path.expanduser("~/.local/share/meshfu-loom"))
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=8740)
    s.add_argument("--token")
    s.add_argument("--init")
    s.add_argument("--init-file")
    s.add_argument("--cert")
    s.add_argument("--key")
    t = sub.add_parser("token", help="print the API token")
    t.add_argument("--data", default=os.path.expanduser("~/.local/share/meshfu-loom"))
    sub.add_parser("ports", help="list serial ports")
    r = sub.add_parser("rnode-info", help="read an RNode")
    r.add_argument("port")
    a = p.parse_args(argv)
    if a.cmd == "serve":
        serve(a)
    elif a.cmd == "token":
        from .settings import api_token
        os.makedirs(a.data, mode=0o700, exist_ok=True)
        print(api_token(a.data))
    elif a.cmd == "ports":
        from . import rnode
        for x in rnode.ports():
            print("%-20s %-10s %s" % (x["port"], x["usb"] or "", x["description"]))
    elif a.cmd == "rnode-info":
        from . import rnode
        try:
            print("\n".join(rnode.info(a.port)["lines"]))
        except rnode.RNodeError as e:
            sys.exit(str(e))
