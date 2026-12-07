"""Plugins: everything beyond Loom's core.

A plugin is a Python module with
    PLUGIN = {"id": "pages", "title": "...", "description": "...", "needs": ["a program or package it needs"]}
    def setup(loom): ...          # called once Reticulum and LXMF are up; may return an object with
                                  # on_message(row, lxmessage) and stop()
`loom` (a Context) gives the plugin the engine, the store, its own data folder, an `emit(event, data)` whose events
reach API clients as "<id>.<event>", and `router`, a FastAPI router mounted at /api/plugins/<id>.

Loom finds plugins among its own (this package) and in installed packages that declare an entry point in the group
"meshfu_loom.plugins". Only those switched on in the settings are loaded; switching one on or off restarts Loom."""
