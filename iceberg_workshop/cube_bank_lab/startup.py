"""Choose ports for an isolated run without changing the host environment."""
from __future__ import annotations

from polaris_stack.lab import PORTS
from polaris_stack.startup import _choose_ports, _published_ports


def allocate_ports(*, live=False, output_dir, cube_port=14100):
    if isinstance(cube_port, bool) or not isinstance(cube_port, int) or not 1024 <= cube_port <= 65535:
        raise ValueError("cube_port must be an integer TCP port between 1024 and 65535")
    requested = {name: default for name, (_, default) in PORTS.items()}
    requested["cube"] = cube_port
    result = {"status": "OFFLINE_PLAN", "ports": dict(requested), "warnings": [], "ports_checked": False}
    if not live:
        return result
    log_path = output_dir / "port_discovery.log"
    occupied = _published_ports(log_path, result["warnings"])
    result.update(status="PORTS_SELECTED", ports=_choose_ports(requested, occupied), ports_checked=True)
    return result
