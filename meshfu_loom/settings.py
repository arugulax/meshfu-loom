"""The node's settings: one JSON file in the data folder, written atomically and readable only by its owner.

Interfaces are kept here too, as Loom's own descriptions; the Reticulum config is generated from them at start."""
import json, os, secrets, threading

DEFAULTS = {
    "name": "",                     # display name announced; empty until the user sets one
    "transport": False,             # route for others (Reticulum transport)
    "public": True,                 # join the public Reticulum network through community hubs
    "public_notice_seen": False,    # the first-run notice about joining the public network was acknowledged
    "announce_every_min": 30,       # 0 = only by hand
    "propagation_node": "",         # hex hash of the chosen propagation node, "" = none
    "propagation_auto": True,       # choose the nearest heard propagation node when none is chosen
    "pn_legacy": [],                # propagation nodes that took only the older kind of stamp (learned, so no refusal next time)
    "propagation_fallback": True,   # a message that cannot be handed over directly goes to the propagation node
    "sync_every_min": 15,           # collect waiting messages from the propagation node; 0 = only by hand
    "active_identity": "",          # hex hash of the identity in use
    "share_location": False,        # the switch: off, nothing about this node's location leaves it
    "location_precision": 32,       # precision for people with no setting of their own (Meshtastic's bits; 32: exact)
    "location": None,               # this node's location {lat, lon, ...}, shared as Sideband telemetry
    "telemetry_answer": "favorites",  # whose requests for it are answered: nobody, favorites, anyone
    "telemetry_with_messages": False,  # send it along with every message
    "stamp_cost": 0,                # proof of work asked of unknown senders: 0 (off), 8, 12, 16 or 20
    "allow_pipe_interface": False,  # Pipe interfaces start a program: off until the owner switches them on
    "plugins": ["pages"],           # plugins switched on
    "plugin_grants": {},            # plugin id -> the permissions it was allowed (plugin_host.SCOPES)
    "loglevel": 2,
    "interfaces": [],               # [{"name", "type", "enabled", "origin", ...options}]
}


class Settings:
    def __init__(self, data_dir):
        self.dir = data_dir
        self.path = os.path.join(data_dir, "settings.json")
        self.lock = threading.RLock()
        self.values = dict(DEFAULTS)
        if os.path.isfile(self.path):
            with open(self.path, encoding="utf-8") as fh:
                saved = json.load(fh)
            if isinstance(saved, dict):
                self.values.update({k: v for k, v in saved.items() if k in DEFAULTS})
        self.first_run = not os.path.isfile(self.path)

    def __getitem__(self, key):
        with self.lock:
            return self.values[key]

    def get(self, key, default=None):
        with self.lock:
            return self.values.get(key, default)

    def update(self, **changes):
        with self.lock:
            for k in changes:
                if k not in DEFAULTS:
                    raise KeyError(k)
            self.values.update(changes)
            self.save()

    def save(self):
        with self.lock:
            tmp = self.path + ".new"
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(self.values, fh, indent=1)
            os.replace(tmp, self.path)

    def public_view(self):
        """The settings without secrets (interface passphrases are shown as set or not)."""
        with self.lock:
            out = {k: v for k, v in self.values.items() if k != "interfaces"}
            out["interfaces"] = [hide_secrets(i) for i in self.values["interfaces"]]
            return out


def hide_secrets(iface):
    out = dict(iface)
    if out.get("passphrase"):
        out["passphrase"] = None
        out["passphrase_set"] = True
    return out


def api_token(data_dir, given=None):
    """The token the API asks for: given on the command line, or kept in api.token (made on first run)."""
    if given:
        return given
    path = os.path.join(data_dir, "api.token")
    if os.path.isfile(path):
        with open(path, encoding="utf-8") as fh:
            tok = fh.read().strip()
        if tok:
            return tok
    tok = secrets.token_urlsafe(24)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as fh:
        fh.write(tok + "\n")
    return tok
