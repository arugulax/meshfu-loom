# MeshFu Loom

A complete [Reticulum](https://reticulum.network) node with LXMF messaging, set up from a web page instead of a
config file. It runs on its own, with its own page, or inside [MeshFu](https://meshfu.com), which starts it for
each Reticulum radio and shows its messages in MeshFu's inbox, map and bridges.

Loom speaks the same protocols as Sideband, MeshChatX, Columba and Nomad Network: they see a Loom node as one of
their own.

## What it does

- **Interfaces from forms and presets:** local network (automatic), the public Reticulum network through community
  hubs, a RadioHead or any Reticulum node over TCP, a hub for others, LoRa with an RNode, packet radio (KISS, AX.25,
  Direwolf), UDP, I2P, serial and backbone links. Pipe interfaces only when switched on. LoRa settings are checked against the region's band and power limits.
- **RNode provisioning:** read a board that already runs RNode firmware, set it up (mode, radio values, Bluetooth,
  display) and add it as an interface in one step. Loom never writes firmware; flash new boards with a flasher made
  for them.
- **Messages:** direct LXMF conversations with delivery states, replies, reactions, files and pictures. A message
  that cannot be handed over goes to a propagation node; a failed one is tried again when the peer is heard; one to
  a peer not heard yet waits and goes as soon as it is. Large messages over slow radio paths ask first.
- **Propagation nodes:** chosen by hand or the nearest one heard, collected on a schedule.
- **Identities:** several kept, one in use; import and export in Sideband's format.
- **Plugins** for everything beyond that, each off until switched on under Settings, Plugins: Pages (browse Nomad
  Network pages and download files), Page hosting, Propagation node (this node as the area's mailbox), Rooms (group
  chat), Network tools, Monitoring (Prometheus and InfluxDB), Bots, and Remote administration.
- **Location sharing** in Sideband's format, off at first, with a precision for each person and group.
- **An HTTP API and live events**, which Loom's page, MeshFu and other programs use.

## Status

Version 0.98 is a testing preview, released with MeshFu 0.98. Most features work; some bugs remain in less common
setups. Please report what you find in the issues.

## Running it

Loom is not on PyPI yet. Install it from its release on GitHub (Python 3.10 or newer):

```
pip install https://github.com/meshfu-hq/meshfu-loom/releases/download/v0.98.0/meshfu_loom-0.98.0-py3-none-any.whl
meshfu-loom serve                      # http://127.0.0.1:8740/
meshfu-loom token                      # the token the page asks for
```

`serve` takes `--data` (default `~/.local/share/meshfu-loom`), `--host`, `--port`, `--token`, and `--cert` with
`--key` for https. To reach the page from other computers, use `--host 0.0.0.0` with https, or put it behind a
reverse proxy that does.

On first start, a new node joins the public Reticulum network through two community hubs that answer fastest and
finds nodes on the local network. The page says so, with one switch to stay off the public network. Its name is
empty, and announced as such, until you set one.

Other commands: `meshfu-loom ports` lists serial ports; `meshfu-loom rnode-info PORT` reads an RNode.

## Add-ons

Two plugins are packages of their own, because of what they are built on:

- [MeshFu Loom Voice](https://github.com/meshfu-hq/meshfu-loom-voice) (MIT): calls, push to talk, voice rooms and
  voicemail, with the browser as microphone and speaker. It needs LXST, which you install yourself because its license
  does not allow it to be bundled.
- [MeshFu Loom Library](https://github.com/meshfu-hq/meshfu-loom-library) (GPL-3.0-or-later, because of libzim): ZIM
  archives such as Wikipedia served as pages over Reticulum.

## The API

Every route under `/api` takes `Authorization: Bearer <token>`. Live events: a WebSocket at `/api/events`; send
`{"token": "<token>"}` first, then receive `{"ev", "data", "t"}` objects (`message`, `state`, `peer`, `propagation`,
`announced`, and `<plugin>.<event>`). The full list of routes, with descriptions, is at `/api/openapi.json`.

Settings Reticulum reads at start (interfaces, routing for others, the public network, plugins, the identity in
use) are saved at once and applied by `POST /api/restart`; `GET /api/status` lists what waits for it.

## Plugins

A plugin is a Python module with `PLUGIN = {"id", "title", "description"}` and `setup(loom)`, found in
`meshfu_loom.plugins` or through an entry point in the group `meshfu_loom.plugins`. `loom` gives it the engine, the
store, its own data folder, `emit(event, data)` and a FastAPI router mounted at `/api/plugins/<id>`. See
`meshfu_loom/plugins/__init__.py` and the Pages plugin.

## Tests

```
pip install -e ".[test]"
pytest
```

The network tests run real Loom nodes on this computer, linked over TCP, with a real LXMF propagation node (`lxmd`).

## License

MIT (see `LICENSE`). Loom runs on Reticulum and LXMF, installed beside it under the Reticulum License, whose
conditions of use apply to them; see `NOTICE`, which also credits MeshChatX and Reticulum MeshChat.
