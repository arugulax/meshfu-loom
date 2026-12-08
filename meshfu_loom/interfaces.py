"""Reticulum interfaces as forms: the types Loom can set up, their fields, checks and presets, and the Reticulum
config written from them.

An interface is kept as a plain dict: {"name", "type", "enabled", "origin", ...the type's own options}. "origin" says
where it came from ("user", "public" for hubs added by the public-network switch, "managed" for ones the program that
started Loom asked for), so the public-network switch only ever adds or removes its own.

The config is written with Reticulum's own ConfigObj, so names and values are quoted the way Reticulum reads them."""
import ipaddress, json, os, re

HERE = os.path.dirname(os.path.abspath(__file__))

MODES = ("full", "gateway", "access_point", "roaming", "boundary")
PARITY = ("none", "even", "odd")
BANDWIDTHS = (7800, 10400, 15600, 20800, 31250, 41700, 62500, 125000, 250000, 500000)

# Radio rules Loom checks LoRa settings against. Only regions whose limits are well established are listed; with
# "other" nothing is checked and the user is told so. Power is the most a radio may put out at its antenna port.
REGIONS = {
    "us": {"title": "United States, Canada (902-928 MHz)", "low": 902_000_000, "high": 928_000_000, "max_dbm": 30},
    "au": {"title": "Australia, New Zealand (915-928 MHz)", "low": 915_000_000, "high": 928_000_000, "max_dbm": 30},
    "eu868": {"title": "Europe 868 MHz (863-870 MHz)", "low": 863_000_000, "high": 870_000_000, "max_dbm": 14,
              "note": "Europe limits how long a radio may transmit (duty cycle, often 1%): set the airtime limits."},
    "eu433": {"title": "Europe 433 MHz (433.05-434.79 MHz)", "low": 433_050_000, "high": 434_790_000, "max_dbm": 10},
    "other": {"title": "Other (not checked)", "low": 137_000_000, "high": 3_000_000_000, "max_dbm": 30},
}


def F(key, label, kind, required=False, default=None, help="", advanced=False, **more):
    d = {"key": key, "label": label, "kind": kind, "required": required, "default": default, "help": help, "advanced": advanced}
    d.update(more)
    return d


SERIAL = [F("port", "Serial port", "serial", True, help="The device, for example /dev/ttyUSB0."),
          F("speed", "Speed (baud)", "int", True, 9600, min=300, max=4_000_000),
          F("databits", "Data bits", "int", False, 8, min=5, max=8, advanced=True),
          F("parity", "Parity", "choice", False, "none", choices=PARITY, advanced=True),
          F("stopbits", "Stop bits", "int", False, 1, min=1, max=2, advanced=True)]
KISS_TIMING = [F("preamble", "Preamble (ms)", "int", False, 150, min=0, max=5000, advanced=True),
               F("txtail", "TX tail (ms)", "int", False, 10, min=0, max=5000, advanced=True),
               F("persistence", "Persistence", "int", False, 200, min=0, max=255, advanced=True),
               F("slottime", "Slot time (ms)", "int", False, 20, min=0, max=5000, advanced=True),
               F("flow_control", "Flow control", "bool", False, False, advanced=True)]
IDENT = [F("id_callsign", "Station call sign", "callsign", help="Sent at intervals, where the band requires identification (amateur radio)."),
         F("id_interval", "Identify every (seconds)", "int", False, None, min=60, max=86400, advanced=True)]

TYPES = {
    "AutoInterface": {
        "title": "Local network (automatic)",
        "help": "Finds other Reticulum nodes on the same local network (Ethernet or Wi-Fi) by itself. Nothing to set up.",
        "fields": [F("group_id", "Network group", "text", help="Only nodes with the same group find each other. Empty: the common one."),
                   F("devices", "Only these network devices", "list", advanced=True, help="Comma-separated, for example eth0, wlan0."),
                   F("ignored_devices", "Never these network devices", "list", advanced=True),
                   F("discovery_scope", "How far to look", "choice", False, "link", choices=("link", "admin", "site", "organisation", "global"), advanced=True)]},
    "TCPClientInterface": {
        "title": "Connect to a node over the network (TCP)",
        "help": "A link to another Reticulum node or hub on the internet or the local network.",
        "fields": [F("target_host", "Address", "host", True, help="A host name or IP address."),
                   F("target_port", "Port", "port", True, 4242),
                   F("kiss_framing", "KISS framing (software TNC)", "bool", False, False, advanced=True,
                     help="For a packet-radio modem reached over TCP, such as Direwolf's KISS port.")]},
    "TCPServerInterface": {
        "title": "Let other nodes connect here (TCP)",
        "help": "Other nodes can link to this one over the network. Turn on routing for others to make it a hub.",
        "fields": [F("listen_ip", "Listen on", "ip", True, "0.0.0.0", help="0.0.0.0 means every network this computer is on."),
                   F("listen_port", "Port", "port", True, 4242),
                   F("prefer_ipv6", "Prefer IPv6", "bool", False, False, advanced=True)]},
    "BackboneInterface": {
        "title": "Backbone link (TCP, many clients)",
        "help": "A faster TCP link for hubs with many clients (Linux). Fill in an address to connect out, or leave it empty to listen.",
        "fields": [F("target_host", "Connect to (empty: listen)", "host"),
                   F("target_port", "Port to connect to", "port", False, 4242),
                   F("listen_ip", "Listen on", "ip", False, None),
                   F("listen_port", "Port to listen on", "port", False, None)]},
    "UDPInterface": {
        "title": "UDP on a network",
        "help": "Packets over UDP, also as broadcast on a local network. Slow over Wi-Fi broadcast.",
        "fields": [F("listen_ip", "Listen on", "ip", True, "0.0.0.0"), F("listen_port", "Listen port", "port", True, 4242),
                   F("forward_ip", "Send to", "ip", True, "255.255.255.255", help="A broadcast address or one node's address."),
                   F("forward_port", "Send port", "port", True, 4242)]},
    "RNodeInterface": {
        "title": "LoRa radio (RNode)",
        "help": "A LoRa board with RNode firmware, on USB, Bluetooth (ble://name) or Wi-Fi (tcp://address). Every node that "
                "should hear this one must use the same frequency, bandwidth, spreading factor and coding rate.",
        "fields": [F("port", "Port", "serial", True, help="/dev/ttyACM0, ble://RNode 1234 or tcp://10.0.0.5"),
                   F("region", "Region", "choice", True, "us", choices=tuple(REGIONS), loom_only=True),
                   F("frequency", "Frequency (Hz)", "int", True, 914_875_000, min=137_000_000, max=3_000_000_000),
                   F("bandwidth", "Bandwidth (Hz)", "choice", True, 125000, choices=BANDWIDTHS),
                   F("txpower", "Power (dBm)", "int", True, 17, min=0, max=37),
                   F("spreadingfactor", "Spreading factor", "int", True, 8, min=5, max=12),
                   F("codingrate", "Coding rate", "int", True, 5, min=5, max=8),
                   F("airtime_limit_short", "Airtime limit, 15 s (%)", "float", False, None, min=0, max=100, advanced=True),
                   F("airtime_limit_long", "Airtime limit, 1 h (%)", "float", False, None, min=0, max=100, advanced=True),
                   F("flow_control", "Flow control", "bool", False, False, advanced=True)] + IDENT},
    "KISSInterface": {
        "title": "Packet radio TNC (KISS, serial)",
        "help": "A hardware TNC or modem on a serial port, speaking KISS.",
        "fields": SERIAL + KISS_TIMING + IDENT},
    "AX25KISSInterface": {
        "title": "Packet radio TNC with AX.25 call sign",
        "help": "Like KISS, wrapped in AX.25 with your call sign: only needed where the band requires it.",
        "fields": SERIAL + KISS_TIMING + [F("callsign", "Call sign", "callsign", True), F("ssid", "SSID", "int", False, 0, min=0, max=15)]},
    "SerialInterface": {
        "title": "Serial link",
        "help": "A plain serial line: a cable, a data radio or anything that passes bytes.",
        "fields": SERIAL},
    "I2PInterface": {
        "title": "I2P (anonymous network)",
        "help": "Links to other Reticulum nodes over the I2P network, hiding where each node is. Needs the i2pd program "
                "running on this computer. Slow to start: tunnels take a few minutes.",
        "fields": [F("peers", "I2P addresses to connect to", "list", help="Their .b32.i2p addresses, comma-separated."),
                   F("connectable", "Others may connect to this node", "bool", False, False,
                     help="Gives this node an I2P address of its own, shown once it is up.")]},
    "PipeInterface": {
        "title": "Pipe to a program",
        "help": "Starts a program and sends Reticulum's traffic through its input and output: for modems and links "
                "Reticulum does not know. The program runs as the user this node runs as. Only offered when switched on "
                "in Settings.",
        "dangerous": True,
        "fields": [F("command", "Program to start, with its arguments", "command", True),
                   F("respawn_delay", "Restart it after (seconds)", "int", False, 5, min=1, max=3600)]},
}

PIPE = "PipeInterface"

COMMON = [F("enabled", "On", "bool", False, True),
          F("mode", "Mode", "choice", False, "full", choices=MODES, advanced=True,
            help="full: normal. gateway: lets nodes behind it find paths. access_point: quiet, for many clients. "
                 "roaming: a node that moves. boundary: the edge between networks."),
          F("network_name", "Private network name", "text", advanced=True,
            help="With a passphrase, only nodes that know both can use this interface (Reticulum's IFAC)."),
          F("passphrase", "Private network passphrase", "secret", advanced=True),
          F("outgoing", "Send on this interface", "bool", False, True, advanced=True)]


class InterfaceError(ValueError):
    pass


_HOST = re.compile(r"^(?=.{1,253}$)[A-Za-z0-9]([A-Za-z0-9-]{0,62}[A-Za-z0-9])?(\.[A-Za-z0-9]([A-Za-z0-9-]{0,62}[A-Za-z0-9])?)*\.?$")
_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9 ._()-]{0,47}$")
_TEXT = re.compile(r"^[^\x00-\x1f\[\]\"'#=,\\]{0,64}$")
_CALL = re.compile(r"^[A-Za-z0-9]{3,7}(-[0-9]{1,2})?$")
_SERIAL = re.compile(r"^(/dev/[A-Za-z0-9._/-]{1,64}|COM[0-9]{1,3}|ble://[A-Za-z0-9 ._:-]{0,40}|tcp://[A-Za-z0-9.:-]{1,253})$")


def _check(field, value):
    kind, label = field["kind"], field["label"]
    if value is None or value == "":
        if field["required"] and field.get("default") is None:
            raise InterfaceError("%s is needed." % label)
        return None if field.get("default") is None else field["default"]
    try:
        if kind == "bool":
            if isinstance(value, str):
                return value.strip().lower() in ("1", "yes", "true", "on")
            return bool(value)
        if kind in ("int", "port"):
            v = int(value)
            lo, hi = (1, 65535) if kind == "port" else (field.get("min"), field.get("max"))
            if (lo is not None and v < lo) or (hi is not None and v > hi):
                raise InterfaceError("%s must be from %s to %s." % (label, lo, hi))
            return v
        if kind == "float":
            v = float(value)
            if v < field.get("min", v) or v > field.get("max", v):
                raise InterfaceError("%s must be from %s to %s." % (label, field.get("min"), field.get("max")))
            return v
        if kind == "choice":
            choices = field["choices"]
            if isinstance(choices[0], int):
                value = int(value)
            if value not in choices:
                raise InterfaceError("%s must be one of: %s." % (label, ", ".join(map(str, choices))))
            return value
        if kind == "host":
            v = str(value).strip()
            try:
                return str(ipaddress.ip_address(v))
            except ValueError:
                if not _HOST.match(v):
                    raise InterfaceError("%s is not a host name or IP address." % label)
                return v
        if kind == "ip":
            return str(ipaddress.ip_address(str(value).strip()))
        if kind == "serial":
            v = str(value).strip()
            if not _SERIAL.match(v):
                raise InterfaceError("%s is not a serial device, ble:// or tcp:// address." % label)
            return v
        if kind == "callsign":
            v = str(value).strip().upper()
            if not _CALL.match(v):
                raise InterfaceError("%s is not a call sign." % label)
            return v
        if kind == "list":
            items = [x.strip() for x in (value if isinstance(value, list) else str(value).split(",")) if str(x).strip()]
            for x in items:
                if not re.fullmatch(r"[A-Za-z0-9._-]{1,32}", x):
                    raise InterfaceError("%s: %r is not a device name." % (label, x))
            return items or None
        if kind == "command":
            v = str(value).strip()
            if not (1 <= len(v) <= 300) or any(ord(c) < 32 for c in v):
                raise InterfaceError("%s must be 1 to 300 characters on one line." % label)
            return v
        if kind == "secret":
            v = str(value)
            if not (1 <= len(v) <= 128) or any(ord(c) < 32 for c in v) or ('"' in v and "'" in v):
                raise InterfaceError("%s must be 1 to 128 characters, without control characters or both kinds of quotes." % label)
            return v
        v = str(value).strip()                              # text
        if not _TEXT.match(v):
            raise InterfaceError("%s has characters that cannot be used." % label)
        return v
    except (TypeError, ValueError) as e:
        if isinstance(e, InterfaceError):
            raise
        raise InterfaceError("%s: %s is not a valid value." % (label, value))


def validate(data, existing=(), old_name=None, allow_pipe=False):
    """A checked interface dict from what a form sent. `existing`: the interfaces already set up (for name clashes).
    A passphrase left empty on an edit keeps the old one (the page never sees it)."""
    if not isinstance(data, dict):
        raise InterfaceError("Send the interface as an object.")
    kind = data.get("type")
    if kind not in TYPES:
        raise InterfaceError("Unknown interface type. Known: %s." % ", ".join(TYPES))
    if kind == PIPE and not allow_pipe:
        raise InterfaceError("Pipe interfaces are switched off. Switch them on in Settings first.")
    name = str(data.get("name") or "").strip()
    if not _NAME.match(name):
        raise InterfaceError("Give the interface a name: letters, digits, spaces and . _ ( ) -, up to 48.")
    for other in existing:
        if other.get("name", "").lower() == name.lower() and (old_name is None or other["name"] != old_name):
            raise InterfaceError("There is already an interface called %s." % name)
    out = {"name": name, "type": kind, "origin": data.get("origin") if data.get("origin") in ("user", "public", "managed") else "user"}
    for f in COMMON + TYPES[kind]["fields"]:
        v = _check(f, data.get(f["key"]))
        if v is not None:
            out[f["key"]] = v
    if out.get("passphrase") is None and old_name is not None:
        for other in existing:
            if other["name"] == old_name and other.get("passphrase"):
                out["passphrase"] = other["passphrase"]
    if out.get("passphrase") and not out.get("network_name"):
        raise InterfaceError("A private network needs a name as well as a passphrase.")
    if kind == "RNodeInterface":
        region_check(out)
    if kind == "BackboneInterface" and not out.get("target_host") and not (out.get("listen_ip") and out.get("listen_port")):
        raise InterfaceError("Fill in an address to connect to, or an address and port to listen on.")
    return out


def region_check(iface):
    """Refuse LoRa settings outside the region's band or power limit. Returns notes worth showing."""
    reg = REGIONS[iface.get("region", "us")]
    bw = int(iface.get("bandwidth") or 125000)
    f = int(iface["frequency"])
    if f - bw // 2 < reg["low"] or f + bw // 2 > reg["high"]:
        raise InterfaceError("%.4f MHz with %g kHz bandwidth is outside %s." % (f / 1e6, bw / 1000, reg["title"]))
    if int(iface["txpower"]) > reg["max_dbm"]:
        raise InterfaceError("%d dBm is more than %s allows (%d dBm at the radio). Antenna gain counts too." % (int(iface["txpower"]), reg["title"], reg["max_dbm"]))
    return [reg["note"]] if reg.get("note") else []


def describe_types(allow_pipe=False):
    return {"types": {k: {"title": t["title"], "help": t["help"], "fields": COMMON + t["fields"], "dangerous": bool(t.get("dangerous"))}
                      for k, t in TYPES.items() if k != PIPE or allow_pipe},
            "regions": REGIONS, "modes": MODES}


PRESETS = [
    {"id": "public", "title": "Join the public Reticulum network",
     "help": "Links to two community hubs on the internet that answer fastest. Anyone on the public network can then reach this node.",
     "fills": "public"},
    {"id": "local", "title": "My local network", "help": "Finds other Reticulum nodes on this network by itself.",
     "interface": {"name": "Local network", "type": "AutoInterface"}},
    {"id": "radiohead", "title": "Connect to my RadioHead", "help": "A MeshFu RadioHead running Reticulum. Fill in its address.",
     "interface": {"name": "RadioHead", "type": "TCPClientInterface", "target_port": 4242}, "ask": ["target_host"]},
    {"id": "node", "title": "Connect to a Reticulum node", "help": "Another node or hub, on the internet or this network.",
     "interface": {"name": "Reticulum node", "type": "TCPClientInterface", "target_port": 4242}, "ask": ["target_host", "target_port"]},
    {"id": "rnode", "title": "LoRa with my RNode",
     "help": "A LoRa board with RNode firmware. Use the same radio settings as the nodes you want to reach.",
     "interface": {"name": "LoRa", "type": "RNodeInterface", "region": "us", "frequency": 914_875_000, "bandwidth": 125000,
                   "txpower": 17, "spreadingfactor": 8, "codingrate": 5}, "ask": ["port", "region", "frequency"]},
    {"id": "hub", "title": "Run a hub for others",
     "help": "Other nodes connect here, and this node routes for them. Needs a port others can reach.",
     "interface": {"name": "Hub", "type": "TCPServerInterface", "listen_ip": "0.0.0.0", "listen_port": 4242},
     "settings": {"transport": True}},
    {"id": "direwolf", "title": "Packet radio through Direwolf",
     "help": "A sound-card packet modem (Direwolf) on this computer, through its KISS TCP port.",
     "interface": {"name": "Packet radio", "type": "TCPClientInterface", "target_host": "127.0.0.1", "target_port": 8001, "kiss_framing": True}},
]


def hubs():
    """Community hubs Loom may join for the public network (from MeshChatX's bundled list; see NOTICE)."""
    with open(os.path.join(HERE, "data", "hubs.json"), encoding="utf-8") as fh:
        return json.load(fh)["hubs"]


def write_config(path, settings, interfaces, instance_name):
    """Write Reticulum's config file for these settings and interfaces, with Reticulum's own ConfigObj."""
    from RNS.vendor.configobj import ConfigObj
    c = ConfigObj()
    c.filename = path
    c["reticulum"] = {"enable_transport": "Yes" if settings["transport"] else "No", "share_instance": "No",
                      "instance_name": instance_name, "panic_on_interface_error": "No", "respond_to_probes": "Yes"}
    c["logging"] = {"loglevel": str(int(settings.get("loglevel", 2)))}
    c["interfaces"] = {}
    for i in interfaces:
        if i["type"] == PIPE and not settings.get("allow_pipe_interface"):
            continue                                        # switched off: never started, though kept in the list
        sec = {"type": i["type"], "enabled": "Yes" if i.get("enabled", True) else "No"}
        for k, v in i.items():
            if k in ("name", "type", "enabled", "origin", "region", "passphrase_set"):
                continue
            if k == "mode":
                sec["interface_mode"] = v
            elif isinstance(v, bool):
                sec[k] = "Yes" if v else "No"
            elif isinstance(v, list):
                sec[k] = list(v)
            else:
                sec[k] = str(v)
        c["interfaces"][i["name"]] = sec
    tmp = path + ".new"
    with open(tmp, "wb") as fh:
        c.write(fh)
    os.chmod(tmp, 0o600)
    os.replace(tmp, path)
