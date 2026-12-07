"""RNode provisioning: set up a LoRa board that already runs RNode firmware, through Reticulum's own `rnodeconf`.

Only settings commands are ever passed to rnodeconf: read its information and configuration, normal (host-controlled)
or TNC mode with radio values, Bluetooth on, off or pairing, display and LED settings, interference avoidance.
Writing, updating or extracting firmware, bootstrapping or wiping the EEPROM and making signing keys are not reachable
from here: flashing stays with the flashers made for it. A board without RNode firmware is reported as such.

Every successful change is recorded in rnodes.json in the data folder, so the same settings can be put back later."""
import json, os, re, subprocess, sys, threading, time

from . import interfaces as ifs

TIMEOUT = 45
_lock = threading.Lock()                       # one board at a time: rnodeconf owns the port while it runs


class RNodeError(Exception):
    pass


def ports():
    """Serial ports on this computer, USB ones first, with what is known about them."""
    try:
        from serial.tools import list_ports
    except ImportError:
        raise RNodeError("pyserial is not installed (pip install pyserial).")
    out = []
    for p in list_ports.comports():
        out.append({"port": p.device, "description": p.description if p.description != "n/a" else "",
                    "manufacturer": p.manufacturer or "", "product": p.product or "", "serial": p.serial_number or "",
                    "usb": "%04x:%04x" % (p.vid, p.pid) if p.vid is not None else None})
    return sorted(out, key=lambda p: (p["usb"] is None, p["port"]))


def _port(port):
    port = str(port or "").strip()
    if not re.fullmatch(r"(/dev/[A-Za-z0-9._/-]{1,64}|COM[0-9]{1,3})", port):
        raise RNodeError("Not a serial port.")
    return port


def _run(args, busy=()):
    port = args[-1]
    if port in busy:
        raise RNodeError("%s is in use by a Reticulum interface here. Switch that interface off and apply, then try again." % port)
    if not _lock.acquire(timeout=1):
        raise RNodeError("Another board is being set up. Try again in a moment.")
    try:
        p = subprocess.run([sys.executable, "-m", "RNS.Utilities.rnodeconf", "--nocheck"] + args, capture_output=True,
                           text=True, timeout=TIMEOUT, stdin=subprocess.DEVNULL)
    except subprocess.TimeoutExpired:
        raise RNodeError("The board did not answer in %d seconds." % TIMEOUT)
    finally:
        _lock.release()
    text = (p.stdout or "") + (p.stderr or "")
    lines = [re.sub(r"\x1b\[[0-9;]*m", "", l).rstrip() for l in text.splitlines() if l.strip()]
    low = text.lower()
    if "could not find specified port" in low or "port does not exist" in low:
        raise RNodeError("There is no serial port %s." % port)
    if "could not open the specified serial port" in low:
        raise RNodeError("%s could not be opened: another program may be using it, or this user may not be allowed to (the dialout group)." % port)
    if "could not detect a connected rnode" in low or "no rnode firmware" in low or "could not read firmware" in low or "could not download eeprom" in low:
        raise RNodeError("No RNode answered on %s. A board without RNode firmware needs flashing first, with a flasher made for it." % port)
    if p.returncode not in (0, None) and not lines:
        raise RNodeError("rnodeconf stopped with code %s." % p.returncode)
    return lines


def _facts(lines):
    out = {}
    for l in lines:
        m = re.match(r"^\s*\[?[^\]]*\]?\s*([A-Za-z][A-Za-z /()-]{2,40}?)\s*:\s+(.+)$", l)
        if m:
            out[m.group(1).strip().lower().replace(" ", "_")] = m.group(2).strip()
    return out


def info(port, busy=()):
    """What the board is: firmware, hardware, frequency range, mode, and its current configuration."""
    port = _port(port)
    lines = _run(["--info", port], busy)
    conf = _run(["--config", port], busy)
    return {"port": port, "info": _facts(lines), "config": _facts(conf), "lines": lines + conf}


def provision(port, data, busy=(), record_dir=None):
    """Apply settings to a board. data: {"mode": "normal"|"tnc", radio values for tnc (region, frequency, bandwidth,
    txpower, spreadingfactor, codingrate), "bluetooth": "on"|"off"|"pair", "display_intensity": 0-255,
    "display_timeout": seconds, "display_rotation": 0-3, "led_intensity": 0-255, "interference_avoidance": bool}."""
    port = _port(port)
    steps = []
    mode = data.get("mode")
    if mode == "normal":
        steps.append(["--normal"])
    elif mode == "tnc":
        try:
            radio = ifs.validate(dict({"name": "check", "type": "RNodeInterface", "port": port},
                                      **{k: data.get(k) for k in ("region", "frequency", "bandwidth", "txpower", "spreadingfactor", "codingrate")}))
        except ifs.InterfaceError as e:
            raise RNodeError(str(e))
        if radio["spreadingfactor"] < 7:
            raise RNodeError("TNC mode takes a spreading factor from 7 to 12.")
        steps.append(["--tnc", "--freq", str(radio["frequency"]), "--bw", str(radio["bandwidth"]), "--txp", str(radio["txpower"]),
                      "--sf", str(radio["spreadingfactor"]), "--cr", str(radio["codingrate"])])
    elif mode not in (None, ""):
        raise RNodeError("Mode is normal or tnc.")
    bt = data.get("bluetooth")
    if bt:
        flag = {"on": "--bluetooth-on", "off": "--bluetooth-off", "pair": "--bluetooth-pair"}.get(bt)
        if not flag:
            raise RNodeError("Bluetooth is on, off or pair.")
        steps.append([flag])

    def num(key, lo, hi):
        v = data.get(key)
        if v is None or v == "":
            return None
        try:
            v = int(v)
        except (TypeError, ValueError):
            raise RNodeError("%s must be a whole number." % key)
        if not lo <= v <= hi:
            raise RNodeError("%s must be from %d to %d." % (key, lo, hi))
        return str(v)
    for key, flag, lo, hi in (("display_intensity", "--display", 0, 255), ("display_timeout", "--timeout", 0, 86400),
                              ("display_rotation", "--rotation", 0, 3), ("led_intensity", "--np", 0, 255)):
        v = num(key, lo, hi)
        if v is not None:
            steps.append([flag, v])
    ia = data.get("interference_avoidance")
    if ia is not None:
        steps.append(["--ia-enable" if ia else "--ia-disable"])
    if not steps:
        raise RNodeError("Nothing to change.")
    out = []
    for s in steps:
        out += _run(s + [port], busy)
    if record_dir:
        _record(record_dir, port, data)
    return {"port": port, "done": [s[0].lstrip("-") for s in steps], "lines": out}


def _record(folder, port, data):
    path = os.path.join(folder, "rnodes.json")
    try:
        with open(path, encoding="utf-8") as fh:
            book = json.load(fh)
    except (OSError, ValueError):
        book = {}
    book[port] = dict(book.get(port, {}), **{k: v for k, v in data.items() if v not in (None, "")}, t=time.time())
    tmp = path + ".new"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(book, fh, indent=1)
    os.replace(tmp, path)


def records(folder):
    try:
        with open(os.path.join(folder, "rnodes.json"), encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return {}
