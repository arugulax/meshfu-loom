"""Finds, loads and calls plugins (see plugins/__init__.py)."""
import importlib, os, pkgutil, re, traceback
from importlib.metadata import entry_points

from fastapi import APIRouter

from . import plugins as builtin

ID = re.compile(r"^[a-z][a-z0-9_]{1,31}$")


# ---- permissions. A plugin runs inside Loom (Loom itself is a process of its own, apart from MeshFu) and gets only
# what its permissions allow: it declares them in PLUGIN["requires"] and PLUGIN["optional"], an administrator allows
# them when switching it on, and the engine it is handed refuses everything else.
SCOPES = {
    "messages:read": "read this node's messages and contacts",
    "messages:send": "send messages as this node",
    "identity:use": "sign and act as this node (its identity key)",
    "network:raw": "talk on Reticulum directly: links, destinations, paths",
    "propagation:manage": "run or change this node's propagation node",
    "settings:read": "read this node's settings",
    "files:read": "read files kept by this node",
    "files:write": "keep files on this node",
    "engine:full": "use every part of Loom (an older plugin that declares nothing)",
}
ALWAYS = {"Error", "address", "started_t", "emit", "dir", "__class__"}
ENGINE_SCOPE = {"send": "messages:send", "store": "messages:read", "identity": "identity:use", "rns": "network:raw", "router": "network:raw",
                "path_rate": "network:raw", "_probe_rate": "network:raw", "propagation": "settings:read", "settings": "settings:read",
                "_put_file": "files:write", "get_item": "files:read", "set_propagation": "propagation:manage"}


_ENGINES = {}


class PermissionDenied(Exception):
    pass


def declared(meta):
    """(required, optional) permissions of a plugin; one that declares nothing is an older plugin with full access."""
    if "requires" not in meta and "optional" not in meta:
        return ["engine:full"], []
    req = [x for x in meta.get("requires", []) if x in SCOPES]
    return req, [x for x in meta.get("optional", []) if x in SCOPES and x not in req]


class Guarded:
    """The engine as a plugin sees it: each part answers only if the plugin holds the permission it belongs to.

    Plugins run inside Loom's own process, so these permissions keep a well-meaning plugin to what an administrator
    allowed and show what it does; they can't stop code written to get around them (Python inside one process can
    always reach further). Install only plugins you trust."""

    __slots__ = ("_get",)

    def __init__(self, engine, pid, granted):
        def get(name):                                   # the engine stays in this closure, not in an attribute of the proxy
            need = None if name in ALWAYS else ENGINE_SCOPE.get(name, "engine:full")
            if need and need not in granted and "engine:full" not in granted:
                raise PermissionDenied("The %s plugin was not allowed to %s (%s)." % (pid, SCOPES[need], need))
            return getattr(engine, name)
        object.__setattr__(self, "_get", get)

    def __getattr__(self, name):
        return object.__getattribute__(self, "_get")(name)

    def __setattr__(self, name, value):
        raise PermissionDenied("A plugin cannot change Loom's engine.")


class Context:
    def __init__(self, host, pid, granted=()):
        self.id, self.granted = pid, set(granted)
        _ENGINES[id(self)] = host.engine                 # kept apart from the context the plugin is handed
        self.engine = Guarded(host.engine, pid, self.granted)
        self.data_dir = os.path.join(host.engine.dir, "plugins", pid)
        os.makedirs(self.data_dir, mode=0o700, exist_ok=True)
        self.router = APIRouter()
        self._emit = host.engine.emit

    def _need(self, scope):
        if scope not in self.granted and "engine:full" not in self.granted:
            raise PermissionDenied("The %s plugin was not allowed to %s (%s)." % (self.id, SCOPES[scope], scope))

    @property
    def store(self):
        self._need("messages:read")
        return _ENGINES[id(self)].store

    @property
    def settings(self):
        self._need("settings:read")
        return _ENGINES[id(self)].settings

    @property
    def RNS(self):
        self._need("network:raw")
        return _ENGINES[id(self)].RNS

    @property
    def LXMF(self):
        self._need("network:raw")
        return _ENGINES[id(self)].LXMF

    def emit(self, event, data=None):
        self._emit("%s.%s" % (self.id, event), data)


class PluginHost:
    def __init__(self, engine):
        self.engine = engine
        self.loaded = {}              # id -> (module, context, handle)
        self.errors = {}

    def _modules(self):
        found = {}
        for m in pkgutil.iter_modules(builtin.__path__):
            found[m.name] = "meshfu_loom.plugins." + m.name
        try:
            for ep in entry_points(group="meshfu_loom.plugins"):
                found.setdefault(ep.name, ep.value)
        except Exception:
            pass
        return {k: v for k, v in found.items() if ID.match(k)}

    def available(self):
        on = set(self.engine.settings["plugins"])
        out = []
        for pid, modname in sorted(self._modules().items()):
            try:
                meta = dict(getattr(importlib.import_module(modname), "PLUGIN", {}))
            except Exception as e:
                meta = {"title": pid, "description": "Could not be read: %s" % e}
            req, opt = declared(meta)
            out.append({"id": pid, "title": meta.get("title", pid), "description": meta.get("description", ""),
                        "panel": bool(meta.get("panel")), "requires": req, "optional": opt, "granted": self.grants().get(pid, []),
                        "permissions": {k: SCOPES[k] for k in req + opt},
                        "needs": meta.get("needs", []), "enabled": pid in on, "loaded": pid in self.loaded,
                        "error": self.errors.get(pid), "builtin": modname.startswith("meshfu_loom.plugins.")})
        return out

    def grants(self):
        return dict(self.engine.settings.get("plugin_grants") or {})

    def meta(self, pid):
        mods = self._modules()
        return dict(getattr(importlib.import_module(mods[pid]), "PLUGIN", {})) if pid in mods else {}

    def allow(self, pid, optional=()):
        """Switching a plugin on: it gets what it requires and the optional permissions chosen."""
        req, opt = declared(self.meta(pid))
        g = self.grants()
        g[pid] = req + [x for x in optional if x in opt]
        self.engine.settings.update(plugin_grants=g)
        return g[pid]

    def load(self, app):
        mods = self._modules()
        g = self.grants()
        for pid in self.engine.settings["plugins"]:
            if pid in mods and pid not in g:             # switched on before permissions existed: what it requires, once
                try:
                    g[pid] = declared(self.meta(pid))[0]
                except Exception:
                    pass
        if g != self.grants():
            self.engine.settings.update(plugin_grants=g)
        for pid in self.engine.settings["plugins"]:
            if pid not in mods:
                self.errors[pid] = "not installed"
                continue
            try:
                mod = importlib.import_module(mods[pid])
                req = declared(dict(getattr(mod, "PLUGIN", {})))[0]
                if not set(req) <= set(g.get(pid, [])):
                    self.errors[pid] = "It needs permissions that were not allowed: %s. Turn it off and on again to allow them." % ", ".join(sorted(set(req) - set(g.get(pid, []))))
                    continue
                ctx = Context(self, pid, g.get(pid, []))
                handle = mod.setup(ctx)
                # every route of a plugin asks for the node's token, as the rest of the API does
                app.include_router(ctx.router, prefix="/api/plugins/%s" % pid, dependencies=getattr(app.state, "plugin_dependencies", None))
                self.loaded[pid] = (mod, ctx, handle)
            except Exception as e:
                self.errors[pid] = str(e)[:300] or e.__class__.__name__
                traceback.print_exc()

    def panel_path(self, pid):
        """The HTML file a plugin shows in Loom's page (PLUGIN["panel"], beside the module), or None."""
        mods = self._modules()
        if pid not in mods:
            return None
        mod = importlib.import_module(mods[pid])
        name = (getattr(mod, "PLUGIN", {}) or {}).get("panel")
        if not name or "/" in name or "\\" in name or not name.endswith(".html"):
            return None
        path = os.path.join(os.path.dirname(mod.__file__), name)
        return path if os.path.isfile(path) else None

    def on_message(self, row, msg):
        for pid, (_, _, handle) in list(self.loaded.items()):
            fn = getattr(handle, "on_message", None)
            if fn:
                try:
                    fn(row, msg)
                except Exception as e:
                    self.engine.emit("log", {"level": "warning", "text": "plugin %s: %s" % (pid, e)})

    def stop(self):
        for _, _, handle in self.loaded.values():
            fn = getattr(handle, "stop", None)
            if fn:
                try:
                    fn()
                except Exception:
                    pass
