"""Monitoring: this node's numbers (interfaces, traffic, paths, people, messages, propagation) for Prometheus (scraped
from /api/plugins/monitoring/metrics with the API token as a bearer token) and, if set, pushed to InfluxDB.

InfluxDB 2 takes line protocol at <url>/api/v2/write?org=...&bucket=... with "Authorization: Token ..."; the token is
kept in this plugin's settings file (readable by this node's owner only) and never shown again."""
import json, os, re, threading, time, urllib.parse, urllib.request

from fastapi.responses import PlainTextResponse

PLUGIN = {"requires": ["messages:read", "settings:read", "network:raw"], "id": "monitoring", "title": "Monitoring",
          "description": "This node's numbers for Prometheus and InfluxDB (Grafana dashboards).", "panel": "monitoring.html"}
DEFAULTS = {"influx_url": "", "influx_org": "", "influx_bucket": "", "influx_token": "", "every_s": 60}


def _label(v):
    return str(v).replace("\\", "\\\\").replace('"', '\\"').replace("\n", " ")


def _tag(v):
    return re.sub(r"[ ,=]", "_", str(v))


class Monitoring:
    def __init__(self, loom):
        self.loom, self.engine = loom, loom.engine
        self.path = os.path.join(loom.data_dir, "settings.json")
        self.cfg = dict(DEFAULTS)
        if os.path.isfile(self.path):
            with open(self.path, encoding="utf-8") as fh:
                self.cfg.update({k: v for k, v in json.load(fh).items() if k in DEFAULTS})
        self.last_push = {"t": None, "ok": None, "text": ""}
        self.running = True
        r = loom.router
        r.add_api_route("/metrics", self.metrics, methods=["GET"], response_class=PlainTextResponse)
        r.add_api_route("/numbers", self.numbers, methods=["GET"])
        r.add_api_route("/settings", self.get, methods=["GET"])
        r.add_api_route("/settings", self.set, methods=["PUT"])
        threading.Thread(target=self._pusher, daemon=True, name="loom-monitoring").start()

    def numbers(self):
        e, st = self.engine, self.engine.store
        stats = e.rns.get_interface_stats() or {}
        ifaces = [{"name": i.get("short_name") or i.get("name"), "up": 1 if i.get("status") else 0, "rx": i.get("rxb") or 0,
                   "tx": i.get("txb") or 0, "bitrate": i.get("bitrate") or 0, "clients": i.get("clients")} for i in stats.get("interfaces", [])]
        counts = st._one("SELECT SUM(dir='in') AS rx, SUM(dir='out') AS tx, SUM(dir='out' AND state='delivered') AS delivered, "
                         "SUM(dir='out' AND state='failed') AS failed FROM messages") or {}
        prop = e.propagation()
        pn = e.router.compile_stats() if getattr(e.router, "propagation_node", False) else None
        return {"t": time.time(), "interfaces": ifaces, "paths": len(e.rns.get_path_table() or []),
                "peers": (st._one("SELECT COUNT(*) AS n FROM peers") or {}).get("n", 0),
                "positions": (st._one("SELECT COUNT(*) AS n FROM positions") or {}).get("n", 0),
                "messages": {k: int(counts.get(k) or 0) for k in ("rx", "tx", "delivered", "failed")},
                "propagation_node_chosen": 1 if prop.get("node") else 0,
                "mailbox": {"messages": pn["messagestore"]["count"], "bytes": pn["messagestore"]["bytes"], "peers": pn["total_peers"]} if pn else None,
                "uptime_s": int(time.time() - (e.started_t or time.time()))}

    def metrics(self):
        n, me = self.numbers(), self.engine.address
        lines = []

        def m(name, help_, kind, rows):
            lines.append("# HELP loom_%s %s" % (name, help_))
            lines.append("# TYPE loom_%s %s" % (name, kind))
            for labels, v in rows:
                lab = ",".join('%s="%s"' % (k, _label(x)) for k, x in dict(labels, node=me).items())
                lines.append("loom_%s{%s} %s" % (name, lab, v))
        m("interface_up", "Interface is up (1) or down (0).", "gauge", [({"interface": i["name"]}, i["up"]) for i in n["interfaces"]])
        m("interface_rx_bytes_total", "Bytes received on the interface.", "counter", [({"interface": i["name"]}, i["rx"]) for i in n["interfaces"]])
        m("interface_tx_bytes_total", "Bytes sent on the interface.", "counter", [({"interface": i["name"]}, i["tx"]) for i in n["interfaces"]])
        m("interface_bitrate_bps", "The interface's speed.", "gauge", [({"interface": i["name"]}, i["bitrate"]) for i in n["interfaces"]])
        m("paths", "Destinations with a known path.", "gauge", [({}, n["paths"])])
        m("peers", "LXMF peers heard or added.", "gauge", [({}, n["peers"])])
        m("messages_total", "Messages by direction and outcome.", "counter", [({"kind": k}, v) for k, v in n["messages"].items()])
        m("uptime_seconds", "Seconds since Reticulum started.", "gauge", [({}, n["uptime_s"])])
        if n["mailbox"]:
            m("mailbox_messages", "Messages kept by this propagation node.", "gauge", [({}, n["mailbox"]["messages"])])
            m("mailbox_bytes", "Bytes kept by this propagation node.", "gauge", [({}, n["mailbox"]["bytes"])])
        return "\n".join(lines) + "\n"

    def _line_protocol(self):
        n, me, t = self.numbers(), self.engine.address, int(time.time() * 1e9)
        out = ["loom,node=%s paths=%di,peers=%di,uptime=%di,rx_messages=%di,tx_messages=%di,delivered=%di,failed=%di %d" % (
            me, n["paths"], n["peers"], n["uptime_s"], n["messages"]["rx"], n["messages"]["tx"], n["messages"]["delivered"], n["messages"]["failed"], t)]
        for i in n["interfaces"]:
            out.append("loom_interface,node=%s,interface=%s up=%di,rx=%di,tx=%di,bitrate=%di %d" % (me, _tag(i["name"]), i["up"], i["rx"], i["tx"], i["bitrate"], t))
        return "\n".join(out)

    def push(self):
        c = self.cfg
        url = "%s/api/v2/write?%s" % (c["influx_url"].rstrip("/"), urllib.parse.urlencode({"org": c["influx_org"], "bucket": c["influx_bucket"], "precision": "ns"}))
        req = urllib.request.Request(url, data=self._line_protocol().encode(), method="POST",
                                     headers={"Authorization": "Token " + c["influx_token"], "Content-Type": "text/plain; charset=utf-8"})
        try:
            with urllib.request.urlopen(req, timeout=15) as r:
                self.last_push = {"t": time.time(), "ok": True, "text": "HTTP %d" % r.status}
        except Exception as ex:
            self.last_push = {"t": time.time(), "ok": False, "text": str(getattr(ex, "reason", ex))[:200]}

    def _pusher(self):
        last = 0
        while self.running:
            time.sleep(5)
            c = self.cfg
            if c["influx_url"] and c["influx_bucket"] and c["influx_token"] and time.time() - last >= int(c["every_s"]):
                last = time.time()
                self.push()

    def get(self):
        c = dict(self.cfg)
        c["influx_token_set"] = bool(c.pop("influx_token"))
        return dict(c, last_push=self.last_push)

    def set(self, body: dict):
        c = dict(self.cfg)
        bad = set(body) - set(DEFAULTS)
        if bad:
            raise self.engine.Error("Unknown settings: %s." % ", ".join(sorted(bad)))
        if body.get("influx_url"):
            u = urllib.parse.urlparse(str(body["influx_url"]))
            if u.scheme not in ("http", "https") or not u.hostname:
                raise self.engine.Error("The InfluxDB address starts with http:// or https://.")
        for k in ("influx_url", "influx_org", "influx_bucket"):
            if k in body:
                c[k] = str(body[k] or "").strip()[:300]
        if body.get("influx_token"):                         # left out or empty: the token set before is kept
            c["influx_token"] = str(body["influx_token"]).strip()[:500]
        if "every_s" in body:
            c["every_s"] = max(10, min(int(body["every_s"]), 3600))
        self.cfg = c
        tmp = self.path + ".new"
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(c, fh, indent=1)
        os.replace(tmp, self.path)
        return self.get()

    def stop(self):
        self.running = False


def setup(loom):
    return Monitoring(loom)
