"""What each control of the gateway is worth, in numbers: `uv run python -m harness.scorecard`.

Every case plays an attack and an honest twin against the real gateway over HTTP, once with all
controls on and once with only its own control off. "Off" is a stand-in that this benchmark puts
in while the app is built (lab.py). The product has no such switch.

An attack counts by what happened: what a server received, or which made-up value the client
got. It must work with the control off, or the row proves nothing.
"""
