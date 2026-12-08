"""Finds, loads and calls plugins (see plugins/__init__.py)."""
import importlib, os, pkgutil, re, traceback
from importlib.metadata import entry_points

from fastapi import APIRouter

from . import plugins as builtin

ID = re.compile(r"^[a-z][a-z0-9_]{1,31}$")


class Context:
    def __init__(self, host, pid):
        self.id, self.engine, self.store, self.settings = pid, host.engine, host.engine.store, host.engine.settings
        self.RNS, self.LXMF = host.engine.RNS, host.engine.LXMF
        self.data_dir = os.path.join(host.engine.dir, "plugins", pid)
        os.makedirs(self.data_dir, mode=0o700, exist_ok=True)
        self.router = APIRouter()
        self._emit = host.engine.emit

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
            out.append({"id": pid, "title": meta.get("title", pid), "description": meta.get("description", ""),
                        "panel": bool(meta.get("panel")),
                        "needs": meta.get("needs", []), "enabled": pid in on, "loaded": pid in self.loaded,
                        "error": self.errors.get(pid), "builtin": modname.startswith("meshfu_loom.plugins.")})
        return out

    def load(self, app):
        mods = self._modules()
        for pid in self.engine.settings["plugins"]:
            if pid not in mods:
                self.errors[pid] = "not installed"
                continue
            try:
                mod = importlib.import_module(mods[pid])
                ctx = Context(self, pid)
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
