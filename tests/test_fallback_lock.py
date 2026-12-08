"""LXMF calls a message's failed callback while it holds its outbound processing lock, and handle_outbound waits for
that lock. Loom's fall-back to the propagation node must therefore hand the message back on another thread, or the
whole outbound queue stops for good (seen over LoRa on 2026-12-08)."""
import threading, time, types

import LXMF, RNS

from meshfu_loom.engine import Engine


class Router:
    def __init__(self):
        self.outbound_processing_lock = threading.Lock()
        self.handed = []

    def get_outbound_propagation_node(self):
        return b"\x01" * 16

    def handle_outbound(self, msg):                       # as LXMF does: waits while the lock is held
        while self.outbound_processing_lock.locked():
            time.sleep(0.05)
        self.handed.append(msg)


def test_fallback_does_not_wait_for_the_lock_lxmf_holds():
    e = Engine.__new__(Engine)
    e.LXMF, e.RNS, e.router = LXMF, RNS, Router()
    e.settings = {"pn_legacy": []}
    e.emit = lambda *a, **k: None
    msg = types.SimpleNamespace(try_propagation_on_fail=True, desired_method=LXMF.LXMessage.DIRECT, packed=b"x", delivery_attempts=3)
    e.router.outbound_processing_lock.acquire()           # LXMF's process_outbound is running and calls back
    t = time.time()
    e._failed(msg)
    assert time.time() - t < 1, "the failed callback blocked LXMF's outbound processing"
    assert e.router.handed == []                          # not handed back while LXMF still holds the lock
    e.router.outbound_processing_lock.release()
    deadline = time.time() + 5
    while not e.router.handed and time.time() < deadline:
        time.sleep(0.05)
    assert e.router.handed == [msg] and msg.desired_method == LXMF.LXMessage.PROPAGATED and msg.delivery_attempts == 0
