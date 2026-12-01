"""Environment-driven configuration for the sampling service."""
from __future__ import annotations

import json
import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    devices: dict[str, tuple[str, int]]  # device name -> (host, port)
    pool_ports: tuple[int, ...]          # fixed pool of local UDP ports
    query_timeout_seconds: float         # how long to wait for a reply
    quarantine_seconds: float            # how long a (port, device) pair stays frozen after a timeout
    state_dir: str                       # durable recovery journal directory


def _parse_port_pool(spec: str) -> tuple[int, ...]:
    """Parse e.g. "5001-5005" or "5001,5003,5007-5009" into a tuple of ports."""
    ports: list[int] = []
    for chunk in spec.split(","):
        chunk = chunk.strip()
        if not chunk:
            continue
        if "-" in chunk:
            lo_s, hi_s = chunk.split("-", 1)
            lo, hi = int(lo_s), int(hi_s)
            if hi < lo:
                raise ValueError(f"invalid port range: {chunk!r}")
            ports.extend(range(lo, hi + 1))
        else:
            ports.append(int(chunk))
    deduped = tuple(dict.fromkeys(ports))
    if not deduped:
        raise ValueError("PORT_POOL must contain at least one port")
    for p in deduped:
        if not 1 <= p <= 65535:
            raise ValueError(f"invalid port: {p}")
    return deduped


def _parse_devices(raw: str) -> dict[str, tuple[str, int]]:
    data = json.loads(raw)
    if not isinstance(data, dict) or not data:
        raise ValueError("DEVICES must be a non-empty JSON object mapping name -> host:port")
    devices: dict[str, tuple[str, int]] = {}
    for name, target in data.items():
        host, sep, port_s = str(target).rpartition(":")
        if not sep or not host:
            raise ValueError(f"invalid target for device {name!r}: {target!r} (expected host:port)")
        devices[str(name)] = (host, int(port_s))
    return devices


def load_settings(env: dict[str, str] | None = None) -> Settings:
    env = os.environ if env is None else env
    devices_raw = env.get(
        "DEVICES",
        '{"thermostat-1": "127.0.0.1:9101", "thermostat-2": "127.0.0.1:9102"}',
    )
    return Settings(
        devices=_parse_devices(devices_raw),
        pool_ports=_parse_port_pool(env.get("PORT_POOL", "5001-5005")),
        query_timeout_seconds=float(env.get("QUERY_TIMEOUT_SECONDS", "2.0")),
        quarantine_seconds=float(env.get("QUARANTINE_SECONDS", "30.0")),
        state_dir=env.get("STATE_DIR", "/var/lib/coldstore"),
    )
