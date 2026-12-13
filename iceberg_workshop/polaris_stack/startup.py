"""Prepare a local restart without deleting data or stopping other projects.

Port discovery runs only when explicitly requested with ``live=True``. The selected
environment must be applied before constructing ``PolarisLab``.
"""
from __future__ import annotations

import json
import os
import shutil
import socket
import subprocess
import uuid
from contextlib import ExitStack
from itertools import chain
from pathlib import Path

from .lab import PORTS

PROJECT = "ai-polaris-lab"


def _port_number(value, name):
    if isinstance(value, bool) or not (
        isinstance(value, int) or isinstance(value, str) and value.strip().isdigit()
    ):
        raise ValueError(f"{name} must be an integer TCP port between 1 and 65535")
    value = int(value)
    if not 1 <= value <= 65535:
        raise ValueError(f"{name} must be between 1 and 65535")
    return value


def _endpoints(ports):
    result = {name + "_url": f"http://127.0.0.1:{port}"
              for name, port in ports.items() if name not in {"kafka", "doris_mysql"}}
    result["kafka_bootstrap"] = f"127.0.0.1:{ports['kafka']}"
    result["doris_mysql"] = f"127.0.0.1:{ports['doris_mysql']}"
    return result


def _run(args, log_path, timeout=60, check=True, env=None):
    with log_path.open("a", encoding="utf-8") as log:
        log.write("\n$ " + " ".join(args) + "\n")
        try:
            result = subprocess.run(
                args, cwd=Path(__file__).resolve().parent,
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT, text=True, encoding="utf-8",
                errors="replace", timeout=timeout, check=False, env=env,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            log.write(str(exc) + "\n")
            raise RuntimeError(f"Docker command could not complete: {exc}\nLog: {log_path}") from exc
        log.write(result.stdout or "")
    if check and result.returncode:
        raise RuntimeError(
            f"Docker command failed ({result.returncode}): {' '.join(args)}\n"
            f"{(result.stdout or '')[-4000:]}\nLog: {log_path}"
        )
    return result


def _published_ports(log_path, warnings):
    """Inspect only published port metadata; never log other containers' env."""
    try:
        ids = _run(["docker", "ps", "-q"], log_path).stdout.split()
        if not ids:
            return set()
        output = _run(
            ["docker", "inspect", "--format", "{{json .NetworkSettings.Ports}}", *ids],
            log_path,
        ).stdout
        occupied = set()
        for line in output.splitlines():
            bindings = json.loads(line)
            if bindings is None:
                continue
            if not isinstance(bindings, dict):
                raise ValueError("Unexpected Docker port metadata")
            for internal_port, publications in bindings.items():
                if internal_port.endswith("/tcp"):
                    for binding in publications or []:
                        occupied.add(_port_number(binding["HostPort"], "Docker HostPort"))
        return occupied
    except (RuntimeError, ValueError, KeyError, TypeError, AttributeError) as exc:
        warnings.append("Docker port inventory unavailable; using local bind checks: " + str(exc))
        return set()


def _choose_ports(requested, occupied):
    selected = {}
    # Keep each successful probe socket until the complete allocation is chosen.
    with ExitStack() as reserved:
        for name, preferred in requested.items():
            tried = set()
            candidates = chain(range(preferred, min(preferred + 100, 65536)),
                               range(28000, 29000))
            for candidate in candidates:
                if candidate in tried or candidate in occupied or candidate in selected.values():
                    continue
                tried.add(candidate)
                probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                try:
                    if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
                        probe.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
                    probe.bind(("127.0.0.1", candidate))
                except OSError:
                    probe.close()
                    continue
                reserved.callback(probe.close)
                selected[name] = candidate
                break
            else:
                raise RuntimeError(f"No available local TCP port found for {name}; choose another preferred port")
    return selected


def prepare_restart(*, live=False, restart=True, preferred_ports=None, output_dir=None):
    """Stop this lab if requested, select free host ports, then set its environment.

    ``preferred_ports`` uses logical names from ``PORTS``, such as ``flink``.
    Explicit preferences override existing environment variables. Otherwise existing
    environment variables win; the restart notebook's default Flink port is 28081.
    Named volumes are preserved. Ports are checked, not permanently reserved: another
    program may still claim one before Docker starts.
    """
    if preferred_ports is None:
        preferred_ports = {}
    if not isinstance(preferred_ports, dict):
        raise ValueError("preferred_ports must be a dictionary using the service names in PORTS")
    unknown = set(preferred_ports) - set(PORTS)
    if unknown:
        raise ValueError("Unknown preferred port names: " + ", ".join(map(str, unknown)))
    requested = {
        name: _port_number(preferred_ports.get(name, os.environ.get(
            env, 28081 if name == "flink" else default)), name)
        for name, (env, default) in PORTS.items()
    }
    result = {
        "status": "OFFLINE_PLAN", "live": bool(live), "project": PROJECT,
        "restart_requested": bool(restart), "requested_ports": requested,
        "ports": dict(requested),
        "env": {PORTS[name][0]: str(port) for name, port in requested.items()},
        "urls": _endpoints(requested), "changes": [], "ports_checked": False,
        "log_path": None, "warnings": [], "volumes_deleted": False,
    }
    if not live:
        return result
    if not shutil.which("docker"):
        raise RuntimeError("Docker is not on PATH. Start Docker Desktop with Linux containers.")

    folder = Path(__file__).resolve().parent
    output = Path(output_dir) if output_dir else folder.parent / "outputs" / ("restart_" + uuid.uuid4().hex[:12])
    output.mkdir(parents=True, exist_ok=True)
    log_path = (output / "startup.log").resolve()
    result["log_path"] = str(log_path)
    server_os = _run(["docker", "version", "--format", "{{.Server.Os}}"], log_path, 30).stdout.strip()
    if server_os != "linux":
        raise RuntimeError(f"This lab needs Docker Linux containers; server reported {server_os!r}. Log: {log_path}")
    compose = ["docker", "compose", "--project-name", PROJECT, "-f", str(folder / "compose.yaml")]
    compose_env = {**os.environ, **result["env"]}
    _run(compose + ["config", "--quiet"], log_path, 30, env=compose_env)
    if restart:
        _run(compose + ["down", "--remove-orphans"], log_path, 180, env=compose_env)
    else:
        existing = _run(["docker", "ps", "-aq", "--filter", f"label=com.docker.compose.project={PROJECT}"], log_path).stdout.strip()
        if existing:
            raise RuntimeError(
                f"The {PROJECT} project already has containers. Use restart=True for a clean restart "
                f"with data volumes preserved, or keep using the existing lab instance. Log: {log_path}"
            )

    occupied = _published_ports(log_path, result["warnings"])
    try:
        ports = _choose_ports(requested, occupied)
    except RuntimeError as exc:
        raise RuntimeError(f"{exc}\nLog: {log_path}") from exc
    env = {PORTS[name][0]: str(port) for name, port in ports.items()}
    result.update(
        status="READY_TO_START", ports=ports, env=env, urls=_endpoints(ports), ports_checked=True,
        changes=[{"service": name, "requested": requested[name], "selected": port}
                 for name, port in ports.items() if requested[name] != port],
    )
    # Apply only after all nine ports have been selected successfully.
    os.environ.update(env)
    (output / "startup.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    return result
