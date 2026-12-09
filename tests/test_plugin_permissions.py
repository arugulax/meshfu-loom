"""Loom plugins run inside Loom but get only what their permissions allow."""
import types

import pytest

from meshfu_loom import plugin_host as H


class Engine:
    Error = ValueError
    address = "ab" * 16

    def __init__(self, tmp):
        self.dir, self.settings, self.store, self.RNS, self.LXMF = str(tmp), {"plugins": [], "plugin_grants": {}}, object(), object(), object()
        self.identity = "the node's key"

    def send(self, *a):
        return "sent"

    def emit(self, *a):
        pass


def test_a_plugin_gets_only_what_it_was_allowed(tmp_path):
    host = types.SimpleNamespace(engine=Engine(tmp_path))
    ctx = H.Context(host, "bots", ["messages:read", "messages:send"])
    assert ctx.engine.send() == "sent" and ctx.store is host.engine.store and ctx.engine.address == "ab" * 16
    for touch in (lambda: ctx.engine.identity, lambda: ctx.RNS, lambda: ctx.settings, lambda: ctx.engine.something_new):
        with pytest.raises(H.PermissionDenied):
            touch()
    with pytest.raises(H.PermissionDenied):
        ctx.engine.identity = "another"


def test_declared_permissions():
    assert H.declared({"requires": ["network:raw", "nonsense"], "optional": ["identity:use", "network:raw"]}) == (["network:raw"], ["identity:use"])
    assert H.declared({"title": "old"}) == (["engine:full"], [])            # an older plugin that declares nothing
    full = H.Context(types.SimpleNamespace(engine=Engine("/tmp")), "old", ["engine:full"])
    assert full.engine.identity == "the node's key" and full.RNS is not None
