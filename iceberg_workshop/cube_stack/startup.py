"""Prepare notebook 06 after earlier lab runs, preserving named data volumes."""
from __future__ import annotations

import os
from pathlib import Path

from polaris_stack.startup import _choose_ports, _published_ports, _run, prepare_restart

from .lab import CUBE_PROJECT


def prepare_cube_restart(*, live=False, output_dir=None):
    """Restart only the two workshop projects and configure their host ports."""
    try:
        requested = int(os.environ.get("CUBE_LAB_API_PORT", "14000"))
    except ValueError as exc:
        raise ValueError("CUBE_LAB_API_PORT must be an integer from 1024 to 65535") from exc
    if not 1024 <= requested <= 65535:
        raise ValueError("CUBE_LAB_API_PORT must be between 1024 and 65535")
    if not live:
        return {"status": "OFFLINE_PLAN", "cube_port": requested, "ports_checked": False,
                "projects": [CUBE_PROJECT, "ai-polaris-lab"], "volumes_deleted": False}

    folder = Path(__file__).resolve().parent
    output = Path(output_dir) if output_dir else folder.parent / "outputs" / "cube_restart"
    output.mkdir(parents=True, exist_ok=True)
    log_path = (output / "startup.log").resolve()
    print("Restarting the Cube workshop containers; named data volumes are preserved.", flush=True)
    _run(["docker", "compose", "--project-name", CUBE_PROJECT, "-f", str(folder / "compose.yaml"),
          "down", "--remove-orphans"], log_path, timeout=180)
    base = prepare_restart(live=True, restart=True, output_dir=output / "polaris")
    warnings = []
    occupied = _published_ports(log_path, warnings) | set(base["ports"].values())
    port = _choose_ports({"cube": requested}, occupied)["cube"]
    os.environ["CUBE_LAB_API_PORT"] = str(port)
    return {"status": "READY_TO_START", "base": base, "cube_port": port,
            "cube_url": f"http://127.0.0.1:{port}", "ports_checked": True,
            "projects": [CUBE_PROJECT, "ai-polaris-lab"], "volumes_deleted": False,
            "log_path": str(log_path), "warnings": warnings}
