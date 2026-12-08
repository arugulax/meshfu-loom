#!/usr/bin/env python3
"""Stress test for Reticulum with MeshFu Loom nodes, our own only.

Two modes:

  ip     Starts its own private Reticulum network on this computer: a hub node (a TCP server on 127.0.0.1) and
         N client nodes, all with "public network" off, so nothing reaches anyone else's nodes. Then loads it:
         messages between random pairs at a set rate, files, group messages, page requests and remote
         commands, and reports what arrived, how fast, and how much CPU and memory the nodes used.

           python3 tools/stress.py ip --nodes 8 --minutes 5 --rate 2

  radio  Loads nodes that are already running (ours, over a radio), given as URL and token. Gentle by default:
         a radio link carries a few kilobits a second and is shared, so the rate is per minute, the airtime of
         what is sent is estimated, and the run stops itself when it would pass the duty cycle set.

           python3 tools/stress.py radio --node http://127.0.0.1:18761=TOKEN --node http://127.0.0.1:18762=TOKEN \\
               --minutes 10 --per-minute 4 --duty 10

Every node is checked first: a node on the public Reticulum network is refused (this test is for our own nodes
only), and in radio mode every node must answer with its token. The report is printed and written as JSON.
"""
import argparse, base64, json, os, random, shutil, signal, socket, statistics, subprocess, sys, tempfile, threading, time
import urllib.error, urllib.request

# ---- talking to a node ---------------------------------------------------------------------------------------------
class Node:
    def __init__(self, url, token, name=None, proc=None):
        self.url, self.token, self.name, self.proc, self.address = url.rstrip("/"), token, name, proc, None

    def call(self, method, path, body=None, timeout=60):
        req = urllib.request.Request(self.url + path, method=method, data=json.dumps(body).encode() if body is not None else None,
                                     headers={"Authorization": "Bearer " + self.token, "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read() or b"null")
        except urllib.error.HTTPError as e:
            try:
                detail = json.loads(e.read()).get("detail")
            except Exception:
                detail = None
            raise RuntimeError("%s %s: HTTP %d %s" % (method, path, e.code, detail or ""))

    def ready(self, seconds=90):
        t = time.time()
        while time.time() - t < seconds:
            try:
                self.call("GET", "/api/hello", timeout=5)
                return True
            except Exception:
                time.sleep(1)
        return False

    def check_ours(self):
        """Refuse a node on the public network: this test loads our own nodes only."""
        s = self.call("GET", "/api/status")
        if s.get("public"):
            raise SystemExit("%s is on the public Reticulum network; this test is for our own nodes only. Switch it off first." % self.url)
        self.address = s["me"]["address"]
        self.name = self.name or s["me"].get("name") or self.address[:8]
        return s


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def start_node(py, folder, name, port, ifaces, plugins, token, **more):
    init = dict({"public": False, "name": name, "interfaces": ifaces, "plugins": plugins, "announce_every_min": 0}, **more)
    log = open(os.path.join(folder, "log.txt"), "w")
    p = subprocess.Popen([py, "-m", "meshfu_loom", "serve", "--data", folder, "--port", str(port), "--token", token, "--init", json.dumps(init)],
                         stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
    return Node("http://127.0.0.1:%d" % port, token, name, p)


def proc_usage(pid):
    """CPU seconds and resident memory (MB) of a process, from /proc (Linux)."""
    try:
        with open("/proc/%d/stat" % pid) as fh:
            f = fh.read().rsplit(")", 1)[1].split()
        tick = os.sysconf("SC_CLK_TCK")
        cpu = (int(f[11]) + int(f[12])) / tick
        with open("/proc/%d/status" % pid) as fh:
            rss = next(int(l.split()[1]) for l in fh if l.startswith("VmRSS:")) / 1024
        return cpu, rss
    except Exception:
        return None, None


# ---- the load -------------------------------------------------------------------------------------------------------
class Load:
    def __init__(self, nodes, args):
        self.nodes, self.args = nodes, args
        self.sent, self.lock, self.errors = [], threading.Lock(), []
        self.airtime = 0.0                                   # seconds of radio time estimated (radio mode)

    def _airtime(self, nbytes):
        """Estimated airtime at the slowest common LoRa setting used (SF8, 125 kHz, 4/5: about 3.1 kbit/s), with
        Reticulum's overhead and a proof back; rough, on purpose on the high side."""
        return (nbytes + 120) * 8 / 3125.0 * 1.6

    def send_one(self, kind):
        a, b = random.sample(self.nodes, 2)
        text = "stress %s %s %06d" % (kind, time.strftime("%H:%M:%S"), random.randrange(10 ** 6))
        body = {"peer": b.address, "text": text}
        size = len(text)
        if kind == "file":
            n = random.choice(self.args.file_sizes)
            body["files"] = [{"name": "stress-%d.bin" % n, "data_b64": base64.b64encode(os.urandom(n)).decode()}]
            size += n
        if self.args.mode == "radio":
            cost = self._airtime(size)
            if self.airtime + cost > self.args.minutes * 60 * self.args.duty / 100:
                return False                                 # past the duty cycle: skip
            self.airtime += cost
        t = time.time()
        try:
            r = a.call("POST", "/api/messages", body)
            row = {"kind": kind, "from": a.address, "to": b.address, "hash": r.get("hash"), "text": text, "bytes": size, "t": t,
                   "state": r.get("state"), "done_t": None, "received": False}
        except Exception as e:
            row = {"kind": kind, "from": a.address, "to": b.address, "hash": None, "text": text, "bytes": size, "t": t, "state": "refused",
                   "error": str(e)[:200], "done_t": None, "received": False}
        with self.lock:
            self.sent.append(row)
        return True

    def group_round(self):
        a = random.choice(self.nodes)
        members = [n.address for n in self.nodes if n is not a]
        try:
            g = a.call("POST", "/api/groups", {"name": "stress %d" % random.randrange(1000), "members": members})
            r = a.call("POST", "/api/groups/%s/messages" % g["id"], {"text": "stress group %s" % time.strftime("%H:%M:%S")})
            with self.lock:
                for m in r.get("messages", []):
                    self.sent.append({"kind": "group", "gid": g["id"], "from": a.address, "to": m.get("peer"), "hash": m.get("hash"), "text": m.get("content"),
                                      "bytes": len(m.get("content") or ""), "t": time.time(), "state": m.get("state"), "done_t": None, "received": False})
        except Exception as e:
            self.errors.append("group: %s" % e)

    def run(self):
        a = self.args
        end = time.time() + a.minutes * 60
        every = 60.0 / a.per_minute if a.mode == "radio" else 1.0 / a.rate
        kinds = ["text"] * 8 + ["file"] * (2 if a.files else 0)
        workers = []
        last_group = time.time()
        while time.time() < end:
            k = random.choice(kinds)
            th = threading.Thread(target=self.send_one, args=(k,), daemon=True)
            th.start()
            workers.append(th)
            if a.groups and time.time() - last_group > 60:
                last_group = time.time()
                threading.Thread(target=self.group_round, daemon=True).start()
            time.sleep(every * random.uniform(0.5, 1.5))
        for th in workers:
            th.join(timeout=60)

    def watch(self, stop):
        """Notes each outcome as it happens, while the load runs (so the times are the real ones)."""
        while not stop.is_set():
            self._poll()
            stop.wait(2)

    def settle(self, seconds):
        """Waits for outcomes: each sent message delivered or failed at its sender, and seen at its receiver."""
        t = time.time()
        while time.time() - t < seconds and self._poll():
            time.sleep(3)
        self._received()

    def _poll(self):
        """One look at every sender's messages. Returns how many are still open."""
        by = {n.address: n for n in self.nodes}
        with self.lock:
            open_ = [r for r in self.sent if r["hash"] and r["done_t"] is None]
        if open_:
            for frm in {r["from"] for r in open_}:
                for to in {r["to"] for r in open_ if r["from"] == frm}:
                    try:
                        msgs = by[frm].call("GET", "/api/messages?peer=" + to + "&limit=1000")["messages"]
                        for gid in {r["gid"] for r in open_ if r.get("gid") and r["from"] == frm and r["to"] == to}:
                            for m in by[frm].call("GET", "/api/groups/%s/messages" % gid)["messages"]:
                                msgs.append(m)
                                msgs += [{"hash": None, "state": st, "peer": p} for p, st in (m.get("deliveries") or {}).items()]
                    except Exception:
                        continue
                    states = {m["hash"]: m["state"] for m in msgs if m.get("hash")}
                    for m in msgs:                           # a group message is shown once, with each member's state
                        if not m.get("hash") and m.get("peer") == to:
                            for r in open_:
                                if r.get("gid") and r["from"] == frm and r["to"] == to and r["done_t"] is None and m["state"] in ("delivered", "failed"):
                                    states[r["hash"]] = m["state"]
                    for r in open_:
                        if r["from"] == frm and r["to"] == to and states.get(r["hash"]) in ("delivered", "failed", "rejected", "cancelled"):
                            r["state"], r["done_t"] = states[r["hash"]], time.time()
        return sum(1 for r in open_ if r["done_t"] is None)

    def _received(self):
        by = {n.address: n for n in self.nodes}
        for frm in {r["from"] for r in self.sent}:            # what each receiver actually has
            for to in {r["to"] for r in self.sent if r["from"] == frm}:
                try:
                    got = {m["content"] for m in by[to].call("GET", "/api/messages?peer=" + frm + "&limit=2000")["messages"] if m["dir"] == "in"}
                    for gid in {r["gid"] for r in self.sent if r.get("gid") and r["from"] == frm and r["to"] == to}:
                        try:
                            got |= {m["content"] for m in by[to].call("GET", "/api/groups/%s/messages" % gid)["messages"] if m["dir"] == "in"}
                        except Exception:
                            pass
                except Exception:
                    got = set()
                for r in self.sent:
                    if r["from"] == frm and r["to"] == to:
                        r["received"] = r["text"] in got


def percentile(xs, p):
    if not xs:
        return None
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(len(xs) * p / 100))], 1)


def report(load, nodes, usage, started, args):
    rows = load.sent
    out = {"mode": args.mode, "nodes": len(nodes), "minutes": args.minutes, "started": started, "sent": len(rows), "kinds": {}, "errors": load.errors[:20]}
    for kind in sorted({r["kind"] for r in rows}):
        rs = [r for r in rows if r["kind"] == kind]
        lat = [r["done_t"] - r["t"] for r in rs if r["state"] == "delivered" and r["done_t"]]
        out["kinds"][kind] = {"sent": len(rs), "delivered": sum(r["state"] == "delivered" for r in rs), "failed": sum(r["state"] in ("failed", "rejected") for r in rs),
                              "refused": sum(r["state"] == "refused" for r in rs), "unresolved": sum(r["done_t"] is None and r["state"] != "refused" for r in rs),
                              "received": sum(r["received"] for r in rs), "bytes": sum(r["bytes"] for r in rs),
                              "seconds_p50": percentile(lat, 50), "seconds_p90": percentile(lat, 90), "seconds_max": percentile(lat, 100)}
    if args.mode == "radio":
        out["airtime_estimated_s"] = round(load.airtime, 1)
    out["usage"] = usage
    return out


def print_report(r):
    print("\n== Reticulum stress test: %s mode, %d nodes, %s min, %d sent" % (r["mode"], r["nodes"], r["minutes"], r["sent"]))
    print("%-7s %6s %9s %6s %7s %10s %9s %7s %7s %7s" % ("kind", "sent", "delivered", "failed", "refused", "unresolved", "received", "p50 s", "p90 s", "max s"))
    for k, v in r["kinds"].items():
        print("%-7s %6d %9d %6d %7d %10d %9d %7s %7s %7s" % (k, v["sent"], v["delivered"], v["failed"], v["refused"], v["unresolved"], v["received"],
                                                             v["seconds_p50"], v["seconds_p90"], v["seconds_max"]))
    if "airtime_estimated_s" in r:
        print("estimated airtime used: %.0f s" % r["airtime_estimated_s"])
    for name, u in (r.get("usage") or {}).items():
        print("node %-12s cpu %6.1f s   memory %6.1f MB" % (name, u["cpu_s"] or 0, u["rss_mb"] or 0))
    for e in r["errors"]:
        print("error:", e)


# ---- main -------------------------------------------------------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("mode", choices=("ip", "radio"))
    ap.add_argument("--nodes", type=int, default=6, help="ip: client nodes to start (besides the hub)")
    ap.add_argument("--minutes", type=float, default=3)
    ap.add_argument("--rate", type=float, default=2, help="ip: messages per second, over all nodes")
    ap.add_argument("--per-minute", type=float, default=3, help="radio: messages per minute, over all nodes")
    ap.add_argument("--duty", type=float, default=10, help="radio: most of the time the radio may be busy with this test, in percent")
    ap.add_argument("--node", action="append", default=[], help="radio: URL=TOKEN of a node of ours (twice or more)")
    ap.add_argument("--files", action="store_true", help="send files too (a fifth of the messages)")
    ap.add_argument("--file-sizes", type=lambda s: [int(x) for x in s.split(",")], default=[1000, 20000, 100000])
    ap.add_argument("--groups", action="store_true", help="a group message to everyone each minute")
    ap.add_argument("--settle", type=float, default=None, help="seconds to wait for outcomes after the load (default: ip 120, radio 900)")
    ap.add_argument("--out", default=None, help="where to write the JSON report")
    ap.add_argument("--python", default=sys.executable, help="ip: the Python that has meshfu-loom installed")
    ap.add_argument("--keep", action="store_true", help="ip: keep the nodes' folders afterwards")
    args = ap.parse_args()
    if args.mode == "radio":
        args.file_sizes = [min(x, 2000) for x in args.file_sizes]       # a radio link: small files only
        if len(args.node) < 2:
            ap.error("radio mode needs at least two --node URL=TOKEN")
    started = time.strftime("%Y-%m-%dT%H:%M:%S")
    nodes, tmp = [], None
    try:
        if args.mode == "ip":
            tmp = tempfile.mkdtemp(prefix="loom-stress-")
            token = base64.b16encode(os.urandom(16)).decode().lower()
            hub_port = free_port()
            hub_dir = os.path.join(tmp, "hub")
            os.makedirs(hub_dir)
            hub = start_node(args.python, hub_dir, "Stress hub", free_port(),
                             [{"name": "Hub", "type": "TCPServerInterface", "listen_ip": "127.0.0.1", "listen_port": hub_port}], ["pages"], token, transport=True)
            nodes.append(hub)
            if not hub.ready():
                raise SystemExit("The hub node did not start; see %s/log.txt" % hub_dir)
            for i in range(args.nodes):
                d = os.path.join(tmp, "n%02d" % i)
                os.makedirs(d)
                nodes.append(start_node(args.python, d, "Stress %02d" % i, free_port(),
                                        [{"name": "To hub", "type": "TCPClientInterface", "target_host": "127.0.0.1", "target_port": hub_port}], ["pages"], token))
            for n in nodes:
                if not n.ready():
                    raise SystemExit("A node did not start: %s" % n.name)
        else:
            for spec in args.node:
                url, _, tok = spec.partition("=")
                nodes.append(Node(url, tok))
        for n in nodes:
            n.check_ours()
        print("nodes:", ", ".join("%s %s" % (n.name, n.address[:8]) for n in nodes))
        # everyone hears everyone before the load starts
        for n in nodes:
            n.call("POST", "/api/announce")
        t = time.time()
        want = {(a.address, b.address) for a in nodes for b in nodes if a is not b}
        while want and time.time() - t < (120 if args.mode == "ip" else 600):
            for a in nodes:
                known = {p["hash"] for p in a.call("GET", "/api/peers")["peers"]}
                want -= {(a.address, b) for b in known}
            if want:
                time.sleep(5)
                if time.time() - t > 60 and int(time.time() - t) % 60 < 5:
                    for n in nodes:
                        n.call("POST", "/api/announce")
        if want:
            print("warning: %d pairs never heard each other; their messages will wait for a path" % len(want))
        before = {n.name: proc_usage(n.proc.pid) for n in nodes if n.proc}
        load = Load(nodes, args)
        print("loading for %s minutes..." % args.minutes)
        stop = threading.Event()
        watcher = threading.Thread(target=load.watch, args=(stop,), daemon=True)
        watcher.start()
        load.run()
        stop.set()
        watcher.join(timeout=60)
        print("waiting for outcomes...")
        load.settle(args.settle if args.settle is not None else (120 if args.mode == "ip" else 900))
        usage = {}
        for n in nodes:
            if n.proc:
                c0, _ = before.get(n.name, (0, 0))
                c1, rss = proc_usage(n.proc.pid)
                usage[n.name] = {"cpu_s": round((c1 or 0) - (c0 or 0), 1), "rss_mb": round(rss or 0, 1)}
        r = report(load, nodes, usage, started, args)
        print_report(r)
        path = args.out or os.path.abspath("reticulum-stress-%s-%s.json" % (args.mode, started.replace(":", "")))
        with open(path, "w") as fh:
            json.dump(dict(r, messages=load.sent), fh, indent=1)
        print("report:", path)
    finally:
        for n in nodes:
            if n.proc and n.proc.poll() is None:
                os.killpg(n.proc.pid, signal.SIGTERM)
        for n in nodes:
            if n.proc:
                try:
                    n.proc.wait(timeout=20)
                except Exception:
                    os.killpg(n.proc.pid, signal.SIGKILL)
        if tmp and not args.keep:
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
