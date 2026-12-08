"""Switches that start off: pipe interfaces (they start programs) and sharing this node's location."""
import pytest

from meshfu_loom import interfaces as ifs
from meshfu_loom.settings import DEFAULTS

PIPE = {"name": "Modem", "type": "PipeInterface", "command": "/usr/bin/my-modem --port 1"}


def test_switches_start_off():
    assert DEFAULTS["allow_pipe_interface"] is False and DEFAULTS["share_location"] is False


def test_pipe_interface_only_when_allowed(tmp_path):
    assert "PipeInterface" not in ifs.describe_types()["types"]
    with pytest.raises(ifs.InterfaceError):
        ifs.validate(PIPE)
    t = ifs.describe_types(True)["types"]["PipeInterface"]
    assert t["dangerous"] is True
    got = ifs.validate(PIPE, allow_pipe=True)
    assert got["command"] == PIPE["command"] and got["respawn_delay"] == 5
    with pytest.raises(ifs.InterfaceError):
        ifs.validate(dict(PIPE, command="a\nb"), allow_pipe=True)
    cfg = tmp_path / "config"
    ifs.write_config(str(cfg), {"transport": False, "allow_pipe_interface": False}, [got], "x")
    assert "PipeInterface" not in cfg.read_text()                       # switched off later: never started
    ifs.write_config(str(cfg), {"transport": False, "allow_pipe_interface": True}, [got], "x")
    assert "PipeInterface" in cfg.read_text() and "my-modem" in cfg.read_text()


def test_blur_like_meshtastic():
    from meshfu_loom import telemetry as tm
    loc = {"lat": 46.500123, "lon": 7.900456, "alt": 250, "t": 1}
    assert tm.blur(loc, 32) == loc
    for bits in (19, 16, 13, 10):
        b = tm.blur(loc, bits)
        assert "alt" not in b and b["accuracy"] == tm.PRECISION_M[bits]
        # within the square's size of the true place, and the same for every place in that square
        step = 2 ** (32 - bits) / 1e7
        assert abs(b["lat"] - loc["lat"]) <= step and abs(b["lon"] - loc["lon"]) <= step
        assert tm.blur(dict(loc, lat=loc["lat"] + 1e-7), bits)["lat"] in (b["lat"], round(b["lat"] + step, 7))
    with pytest.raises(ValueError):
        tm.blur(loc, 20)
