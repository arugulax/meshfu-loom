"""Telemetry and location in Sideband's format, so Sideband users show on the map and see this node on theirs.

Telemetry is a msgpack map from sensor numbers to readings (FIELD_TELEMETRY); a collector sends several people's at
once (FIELD_TELEMETRY_STREAM: [address, time, packed telemetry, ...] entries). A peer asks for it with the command
{0x01: time} in FIELD_COMMANDS. The format follows MeshChatX's reading of it (0BSD); see NOTICE."""
import math, struct, time

SID_TIME, SID_LOCATION, SID_BATTERY, SID_PHYSICAL_LINK = 0x01, 0x02, 0x04, 0x05
CMD_TELEMETRY_REQUEST = 0x01


def _num(v):
    return v if isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v) else None


def _msgpack():
    from RNS.vendor import umsgpack
    return umsgpack


def unpack_location(p):
    """[lat, lon, alt, speed, bearing, accuracy, time] as packed big-endian integers -> dict, or None."""
    try:
        lat = struct.unpack("!i", p[0])[0] / 1e6
        lon = struct.unpack("!i", p[1])[0] / 1e6
        if not (-90 <= lat <= 90 and -180 <= lon <= 180) or (lat == 0 and lon == 0):
            return None
        out = {"lat": lat, "lon": lon}
        for i, key, fmt, scale in ((2, "alt", "!i", 1e2), (3, "speed", "!I", 1e2), (4, "bearing", "!i", 1e2), (5, "accuracy", "!H", 1e2)):
            if len(p) > i and isinstance(p[i], (bytes, bytearray)):
                out[key] = struct.unpack(fmt, p[i])[0] / scale
        if len(p) > 6 and _num(p[6]):
            out["t"] = float(p[6])
        return out
    except Exception:
        return None


def pack_location(lat, lon, alt=0.0, speed=0.0, bearing=0.0, accuracy=0.0, t=None):
    return [struct.pack("!i", round(lat * 1e6)), struct.pack("!i", round(lon * 1e6)), struct.pack("!i", round((alt or 0) * 1e2)),
            struct.pack("!I", max(0, round((speed or 0) * 1e2))), struct.pack("!i", round((bearing or 0) * 1e2)),
            struct.pack("!H", max(0, min(65535, round((accuracy or 0) * 1e2)))), int(t or time.time())]


def unpack(packed):
    """Packed telemetry -> {"t", "location", "battery", "link"} with whatever it holds, or None."""
    try:
        p = _msgpack().unpackb(packed) if isinstance(packed, (bytes, bytearray)) else packed
    except Exception:
        return None
    if not isinstance(p, dict):
        return None
    out = {}
    if _num(p.get(SID_TIME)):
        out["t"] = float(p[SID_TIME])
    if isinstance(p.get(SID_LOCATION), (list, tuple)):
        loc = unpack_location(p[SID_LOCATION])
        if loc:
            out["location"] = loc
    b = p.get(SID_BATTERY)
    if isinstance(b, (list, tuple)) and len(b) >= 2 and _num(b[0]) is not None:
        out["battery"] = {"percent": b[0], "charging": bool(b[1])}
    pl = p.get(SID_PHYSICAL_LINK)
    if isinstance(pl, (list, tuple)) and len(pl) >= 3:
        out["link"] = {"rssi": _num(pl[0]), "snr": _num(pl[1]), "q": _num(pl[2])}
    return out or None


def pack(location=None, battery=None):
    p = {SID_TIME: int(time.time())}
    if location:
        p[SID_LOCATION] = pack_location(location["lat"], location["lon"], location.get("alt"), location.get("speed"),
                                        location.get("bearing"), location.get("accuracy"), location.get("t"))
    if battery:
        p[SID_BATTERY] = [battery.get("percent"), bool(battery.get("charging"))]
    return _msgpack().packb(p)


def stream_entries(stream):
    """FIELD_TELEMETRY_STREAM -> [(address hex, telemetry dict)]."""
    out = []
    for e in stream if isinstance(stream, (list, tuple)) else []:
        if isinstance(e, (list, tuple)) and len(e) >= 3 and isinstance(e[0], (bytes, bytearray)) and len(e[0]) == 16:
            t = unpack(e[2])
            if t:
                out.append((bytes(e[0]).hex(), t))
    return out


def is_request(fields, commands_key, embedded_key=0x01):
    """True when the message asks for this node's telemetry (Sideband's command, in either field it has used)."""
    for key in (commands_key, embedded_key):
        v = fields.get(key)
        entries = [v] if isinstance(v, dict) else v if isinstance(v, list) else []
        for c in entries:
            if isinstance(c, dict) and CMD_TELEMETRY_REQUEST in c:
                return True
            if isinstance(c, (list, tuple)) and CMD_TELEMETRY_REQUEST in c:
                return True
            if c == CMD_TELEMETRY_REQUEST and not isinstance(c, bool):
                return True
    return False


def valid_location(d):
    """A location given through the API -> clean dict, or raises ValueError."""
    try:
        lat, lon = float(d["lat"]), float(d["lon"])
    except (KeyError, TypeError, ValueError):
        raise ValueError("A location needs lat and lon.")
    if not (-90 <= lat <= 90 and -180 <= lon <= 180):
        raise ValueError("That location is outside the map.")
    out = {"lat": lat, "lon": lon, "t": time.time()}
    for k, lo, hi in (("alt", -1000, 100000), ("speed", 0, 1000), ("bearing", 0, 360), ("accuracy", 0, 650)):
        if d.get(k) is not None:
            v = float(d[k])
            if not (lo <= v <= hi):
                raise ValueError("%s is out of range." % k)
            out[k] = v
    return out


# Meshtastic's position precision: the number of leading bits of the 1e-7 degree coordinates kept (32: exact).
PRECISIONS = (32, 19, 18, 17, 16, 15, 14, 13, 12, 11, 10)
PRECISION_M = {32: 0, 19: 45, 18: 91, 17: 182, 16: 364, 15: 729, 14: 1458, 13: 2915, 12: 5830, 11: 11660, 10: 23320}


def _blur(deg, bits):
    u = round(deg * 1e7) & 0xFFFFFFFF
    u = (u & ((0xFFFFFFFF << (32 - bits)) & 0xFFFFFFFF)) + (1 << (31 - bits))     # the middle of the square, as Meshtastic does
    u &= 0xFFFFFFFF
    return (u - (1 << 32) if u >= 1 << 31 else u) / 1e7


def blur(location, bits):
    """The location as precise as `bits` allows, the way Meshtastic shares it on a channel set to that precision.
    Altitude, speed and bearing go too when it is not exact, and the accuracy says how far off it can be."""
    bits = int(bits)
    if bits not in PRECISIONS:
        raise ValueError("The precision is one of %s." % ", ".join(map(str, PRECISIONS)))
    if bits == 32:
        return dict(location)
    return {"lat": _blur(location["lat"], bits), "lon": _blur(location["lon"], bits), "accuracy": PRECISION_M[bits], "t": location.get("t")}
