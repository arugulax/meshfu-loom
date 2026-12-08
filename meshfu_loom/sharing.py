"""Sharing: this node's location and telemetry (Sideband's format), people's positions for the map, and groups.

A part of the Engine (it reads self.RNS, self.LXMF, self.router, self.store, self.settings)."""
import re, secrets, threading, time

from . import telemetry as tm

ANSWER = ("nobody", "favorites", "anyone")      # whose telemetry requests are answered
GID = re.compile(r"^[0-9a-f]{32}$")
MAX_MEMBERS = 50


class Sharing:
    # ---- this node's location ----------------------------------------------------------------------------------
    def location(self):
        return {"share": bool(self.settings["share_location"]), "location": self.settings["location"], "answer": self.settings["telemetry_answer"],
                "precision": self.settings["location_precision"], "precisions": [{"bits": b, "meters": tm.PRECISION_M[b]} for b in tm.PRECISIONS],
                "with_messages": bool(self.settings["telemetry_with_messages"]), "answer_choices": list(ANSWER)}

    def set_location(self, body):
        """{"share": the on/off switch, "location": {lat, lon, alt, speed, bearing, accuracy} or null, "answer", "with_messages"}. MeshFu sets the
        location from its own location service; a node on its own takes one typed in."""
        ch = {}
        if "location" in body:
            loc = body["location"]
            try:
                ch["location"] = tm.valid_location(loc) if loc else None
            except ValueError as e:
                raise self.Error(str(e))
        if "answer" in body:
            if body["answer"] not in ANSWER:
                raise self.Error("Answer requests from %s." % " / ".join(ANSWER))
            ch["telemetry_answer"] = body["answer"]
        if "precision" in body:
            if body["precision"] not in tm.PRECISIONS:
                raise self.Error("The precision is one of %s." % ", ".join(map(str, tm.PRECISIONS)))
            ch["location_precision"] = int(body["precision"])
        if "share" in body:
            ch["share_location"] = bool(body["share"])
        if "with_messages" in body:
            ch["telemetry_with_messages"] = bool(body["with_messages"])
        if ch:
            self.settings.update(**ch)
        return self.location()

    def _telemetry_packed(self, bits=32):
        if not self.settings["share_location"] or not bits:
            return None
        loc = self.settings["location"]
        return tm.pack(location=tm.blur(loc, bits)) if loc else None

    def _person_share(self, peer):
        """A person's own setting: None (the default applies), 0 (never) or precision bits."""
        return (self.store.peer(peer) or {}).get("loc_share")

    def _precision(self, peer):
        per = self._person_share(peer)
        return per if per else self.settings["location_precision"]

    def _telemetry_for(self, peer, grp, ex):
        """What this node's location looks like in a message to `peer`: a group's own precision for its messages
        (as a Meshtastic channel has), else the person's, else the default; None when it is not to be sent."""
        if not self.settings["share_location"] or ex.get("control") and not ex.get("telemetry"):
            return None
        if grp:
            g = self.store.group(grp) or {}
            return self._telemetry_packed(g.get("loc_share") or 0)
        if ex.get("telemetry"):                       # sent on purpose, or an answer already allowed
            return None if self._person_share(peer) == 0 else self._telemetry_packed(self._precision(peer))
        if self.settings["telemetry_with_messages"] and self._may_answer(peer):
            return self._telemetry_packed(self._precision(peer))
        return None

    def set_person_share(self, peer, bits):
        peer = self._address(peer)
        bits = None if bits is None else int(bits)
        if bits not in (None, 0) and bits not in tm.PRECISIONS:
            raise self.Error("Location for this person: default, never (0) or a precision of %s." % ", ".join(map(str, tm.PRECISIONS)))
        if not self.store.peer(peer):
            raise self.Error("Unknown person.", status=404)
        return self.store.set_loc_share(peer, bits)

    def set_group_share(self, gid, bits):
        g = self._group(gid)
        bits = int(bits or 0)
        if bits not in (None, 0) and bits not in tm.PRECISIONS:
            raise self.Error("Location in this group: off (0) or a precision of %s." % ", ".join(map(str, tm.PRECISIONS)))
        return self.store.set_group_loc_share(g["id"], bits or None)

    def send_telemetry(self, peer):
        """Send this node's location to a peer now."""
        if not self.settings["share_location"]:
            raise self.Error("Location sharing is switched off.")
        if self._person_share(peer) == 0:
            raise self.Error("Location is never shared with this person (their own setting).")
        if not self.settings["location"]:
            raise self.Error("This node has no location to share. Set one first.")
        return self.send(peer, telemetry=True, method="opportunistic")

    def request_telemetry(self, peer):
        """Ask a peer for its location (Sideband answers people it allows)."""
        return self.send(peer, commands=[{tm.CMD_TELEMETRY_REQUEST: 0}], method="opportunistic")

    def _may_answer(self, peer):
        if not self.settings["share_location"]:
            return False
        per = self._person_share(peer)
        if per is not None:
            return per > 0
        who = self.settings["telemetry_answer"]
        if who == "anyone":
            return True
        if who == "favorites":
            return bool((self.store.peer(peer) or {}).get("favorite"))
        return False

    # ---- telemetry heard ---------------------------------------------------------------------------------------
    def _take_telemetry(self, msg, fields, peer):
        """Positions from a message's telemetry. Returns True when the message was only telemetry (or a request), so
        it does not go among the conversations."""
        LXMF = self.LXMF
        signed = getattr(msg, "signature_validated", False)
        hops, via = self._route(msg.source_hash)
        got = False
        if signed and LXMF.FIELD_TELEMETRY in fields:
            t = tm.unpack(fields[LXMF.FIELD_TELEMETRY])
            if t and t.get("location"):
                self._position(peer, t, via)
                got = True
        if signed and LXMF.FIELD_TELEMETRY_STREAM in fields:
            trusted = bool((self.store.peer(peer) or {}).get("favorite"))
            for addr, t in tm.stream_entries(fields[LXMF.FIELD_TELEMETRY_STREAM]):
                if t.get("location") and (addr == peer or trusted) and addr != self.address:
                    self._position(addr, t, via)
                    got = True
        asked = tm.is_request(fields, LXMF.FIELD_COMMANDS)
        if asked:
            if signed and self._may_answer(peer) and self.settings["location"]:
                threading.Thread(target=self._answer, args=(peer,), daemon=True).start()
            else:
                self.emit("log", {"level": "info", "text": "telemetry request from %s not answered" % peer})
        text = msg.content if isinstance(msg.content, (bytes, str)) else b""
        has_body = bool(text.strip() if isinstance(text, (bytes, str)) else text)
        other = any(k in fields for k in (LXMF.FIELD_FILE_ATTACHMENTS, LXMF.FIELD_IMAGE, LXMF.FIELD_AUDIO, LXMF.FIELD_REACTION))
        return (got or asked) and not has_body and not other

    def _answer(self, peer):
        try:
            self.send(peer, telemetry=True, method="opportunistic", quiet=True)
        except Exception as e:
            self.emit("log", {"level": "warning", "text": "telemetry answer failed: %s" % e})

    def _position(self, address, t, via):
        if self.store.blocked(address):
            return
        row = self.store.set_position(address, t["location"], t.get("battery"), via)
        p = self.store.peer(address)
        self.emit("position", dict(row, name=(p or {}).get("name")))

    def positions(self):
        return self.store.positions()

    # ---- groups ------------------------------------------------------------------------------------------------
    def _members(self, members):
        out = []
        for m in members or []:
            m = str(m).strip().lower()
            if not re.match(r"^[0-9a-f]{32}$", m):
                raise self.Error("Members are addresses of 32 hex digits.")
            if m != self.address and m not in out:
                out.append(m)
        if len(out) > MAX_MEMBERS:
            raise self.Error("A group can have up to %d members." % MAX_MEMBERS)
        return out

    def create_group(self, name, members):
        name = str(name or "").strip()[:60]
        if not name or any(ord(c) < 32 for c in name):
            raise self.Error("A group needs a name.")
        members = self._members(members)
        if not members:
            raise self.Error("A group needs at least one member.")
        return self.store.save_group(secrets.token_hex(16), name, members, "here")

    def edit_group(self, gid, name=None, members=None):
        g = self._group(gid)
        name = str(name).strip()[:60] if name is not None else g["name"]
        members = self._members(members) if members is not None else g["members"]
        return self.store.save_group(gid, name or g["name"], members, g["origin"])

    def _group(self, gid):
        g = self.store.group(str(gid or "").lower()) if GID.match(str(gid or "").lower()) else None
        if not g:
            raise self.Error("No such group.", status=404)
        return g

    def send_group(self, gid, text="", files=None, image=None, reply_to=None):
        """One message to every member, each through the best way to them; shown once in the group."""
        g = self._group(gid)
        together = secrets.token_hex(8)
        sent = []
        for m in g["members"]:
            if self.store.blocked(m):
                continue
            sent.append(self.send(m, text=text, files=files, image=image, reply_to=reply_to, group=g, together=together))
        return {"group": gid, "sent": len(sent), "messages": sent}

    def group_view(self, gid, limit=200):
        """The group's messages, with the copies of each message sent to every member shown as one."""
        self._group(gid)
        out, seen = [], {}
        for m in self.store.group_messages(gid, limit * 4):
            key = (m.get("extra") or {}).get("together")
            if m["dir"] == "out" and key:
                if key in seen:
                    seen[key]["deliveries"][m["peer"]] = m["state"]
                    continue
                m = dict(m, deliveries={m["peer"]: m["state"]})
                seen[key] = m
            out.append(m)
        return out[-limit:]

    def _take_group(self, fields, peer):
        """A message that says which group it belongs to: the group is made here when it is new."""
        g = fields.get(self.LXMF.FIELD_GROUP)
        if not isinstance(g, dict):
            return None
        gid, name = g.get(0), g.get(1)
        if not isinstance(gid, (bytes, bytearray)) or len(gid) != 16:
            return None
        gid = bytes(gid).hex()
        name = (name.decode("utf-8", "replace") if isinstance(name, (bytes, bytearray)) else str(name or ""))[:60] or "Group"
        members = [bytes(x).hex() for x in g.get(2) or [] if isinstance(x, (bytes, bytearray)) and len(x) == 16]
        have = self.store.group(gid)
        if not have:
            self.store.save_group(gid, name, [m for m in members + [peer] if m != self.address], "received")
            self.emit("group", self.store.group(gid))
        elif peer not in have["members"]:
            self.store.save_group(gid, have["name"], have["members"] + [peer], have["origin"])
        return gid
