"""Interface checks, the Reticulum config written from them, and RNode provisioning (with rnodeconf stood in for)."""
import subprocess

import pytest

from meshfu_loom import interfaces as ifs, rnode


def test_validate_and_config(tmp_path):
    got = []
    for d in ({"type": "AutoInterface", "name": "Local", "devices": "eth0, wlan0"},
              {"type": "TCPClientInterface", "name": "Hub", "target_host": "rns.example.org", "target_port": "4242", "mode": "roaming"},
              {"type": "RNodeInterface", "name": "LoRa", "port": "/dev/ttyACM0", "region": "us", "frequency": 914875000,
               "bandwidth": 125000, "txpower": 17, "spreadingfactor": 8, "codingrate": 5, "id_callsign": "n0call"},
              {"type": "TCPServerInterface", "name": "Private", "network_name": "team", "passphrase": 'a "quoted" #pass, with comma'}):
        got.append(ifs.validate(d, got))
    assert got[2]["id_callsign"] == "N0CALL" and got[0]["devices"] == ["eth0", "wlan0"]
    path = str(tmp_path / "config")
    ifs.write_config(path, {"transport": True, "loglevel": 3}, got, "loom-x")
    from RNS.vendor.configobj import ConfigObj
    c = ConfigObj(path)
    assert c["reticulum"]["enable_transport"] == "Yes" and c["reticulum"]["share_instance"] == "No"
    assert c["interfaces"]["Private"]["passphrase"] == 'a "quoted" #pass, with comma'          # read back exactly as given
    assert c["interfaces"]["Local"]["devices"] == ["eth0", "wlan0"]
    assert c["interfaces"]["Hub"]["interface_mode"] == "roaming"
    assert "region" not in c["interfaces"]["LoRa"]                                                 # Loom's own, not Reticulum's


@pytest.mark.parametrize("bad, words", [
    ({"type": "TCPClientInterface", "name": "x", "target_host": "a b"}, "host name"),
    ({"type": "TCPClientInterface", "name": "[x]", "target_host": "h"}, "name"),
    ({"type": "RNodeInterface", "name": "x", "port": "/dev/ttyUSB0", "region": "us", "frequency": 868000000, "bandwidth": 125000,
      "txpower": 10, "spreadingfactor": 8, "codingrate": 5}, "outside"),
    ({"type": "RNodeInterface", "name": "x", "port": "/dev/ttyUSB0; rm -rf /", "region": "us", "frequency": 915000000,
      "bandwidth": 125000, "txpower": 10, "spreadingfactor": 8, "codingrate": 5}, "serial"),
    ({"type": "TCPServerInterface", "name": "x", "passphrase": "only a passphrase"}, "name as well"),
    ({"type": "NoSuchInterface", "name": "x"}, "Unknown"),
])
def test_refused(bad, words):
    with pytest.raises(ifs.InterfaceError) as e:
        ifs.validate(bad)
    assert words in str(e.value)


def test_duplicate_names():
    one = ifs.validate({"type": "AutoInterface", "name": "Local"})
    with pytest.raises(ifs.InterfaceError):
        ifs.validate({"type": "AutoInterface", "name": "local"}, [one])
    assert ifs.validate({"type": "AutoInterface", "name": "Local"}, [one], old_name="Local")


class FakeRun:
    def __init__(self, out="ok"):
        self.calls, self.out = [], out

    def __call__(self, args, **kw):
        self.calls.append(args)
        return subprocess.CompletedProcess(args, 0, self.out, "")


def test_provision_builds_only_settings_commands(monkeypatch, tmp_path):
    fake = FakeRun()
    monkeypatch.setattr(rnode.subprocess, "run", fake)
    out = rnode.provision("/dev/ttyACM0", {"mode": "tnc", "region": "us", "frequency": 915000000, "bandwidth": 250000, "txpower": 20,
                                           "spreadingfactor": 9, "codingrate": 5, "bluetooth": "pair", "display_intensity": 80},
                          record_dir=str(tmp_path))
    flat = [a for c in fake.calls for a in c]
    assert out["done"] == ["tnc", "bluetooth-pair", "display"]
    assert all(c[1:4] == ["-m", "RNS.Utilities.rnodeconf", "--nocheck"] and c[-1] == "/dev/ttyACM0" for c in fake.calls)
    for never in ("-a", "--autoinstall", "-u", "--update", "-f", "--flash", "-r", "--rom", "--eeprom-wipe", "-k"):
        assert never not in flat
    assert rnode.records(str(tmp_path))["/dev/ttyACM0"]["frequency"] == 915000000


def test_provision_refusals(monkeypatch):
    monkeypatch.setattr(rnode.subprocess, "run", FakeRun())
    with pytest.raises(rnode.RNodeError):
        rnode.provision("/dev/ttyACM0", {"mode": "tnc", "region": "eu868", "frequency": 868100000, "bandwidth": 125000, "txpower": 22,
                                         "spreadingfactor": 8, "codingrate": 5})
    with pytest.raises(rnode.RNodeError):
        rnode.provision("/dev/ttyACM0; reboot", {"mode": "normal"})
    with pytest.raises(rnode.RNodeError):
        rnode.provision("/dev/ttyACM0", {"mode": "normal"}, busy=["/dev/ttyACM0"])
    monkeypatch.setattr(rnode.subprocess, "run", FakeRun("[2026-12-07] Could not detect a connected RNode"))
    with pytest.raises(rnode.RNodeError) as e:
        rnode.info("/dev/ttyACM0")
    assert "flashing first" in str(e.value)
