"""FastAPI sampling service for legacy UDP thermostats."""
from __future__ import annotations

import asyncio
import socket
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query

from .config import load_settings
from .pool import BusyError, DeviceQueryPool, QueryTimeoutError
from .state import PersistenceError, RecoveryJournal

settings = load_settings()
journal = RecoveryJournal(settings.state_dir)
pool = DeviceQueryPool(
    settings.pool_ports,
    query_timeout=settings.query_timeout_seconds,
    quarantine_seconds=settings.quarantine_seconds,
    journal=journal,
)

QUERY_PAYLOAD = b"TEMP?"

# device name -> resolved (ip, port); filled at startup
resolved_devices: dict[str, tuple[str, int]] = {}
name_by_addr: dict[tuple[str, int], str] = {}


async def _resolve_devices(attempts: int = 30, delay: float = 1.0) -> None:
    """Resolve device hostnames once at startup (retrying while the compose
    network comes up).  Replies are matched by source address, so we pin the
    IP instead of resolving per query."""
    loop = asyncio.get_running_loop()
    for name, (host, port) in settings.devices.items():
        last_exc: Exception | None = None
        for _ in range(attempts):
            try:
                infos = await loop.getaddrinfo(
                    host, port, family=socket.AF_INET, type=socket.SOCK_DGRAM
                )
                addr = (infos[0][4][0], port)
                resolved_devices[name] = addr
                name_by_addr[addr] = name
                break
            except socket.gaierror as exc:
                last_exc = exc
                await asyncio.sleep(delay)
        else:
            raise RuntimeError(f"cannot resolve device {name!r} ({host}:{port}): {last_exc}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Bind the pool ports first so replies to pre-crash queries can arrive
    # immediately, then replay the journal to restore quarantines.
    await pool.start()
    await _resolve_devices()
    await pool.load_recovery()
    yield
    await pool.close()


app = FastAPI(title="Cold-store temperature sampler", version="1.0.0", lifespan=lifespan)


@app.get("/healthz")
async def healthz() -> dict:
    return {"status": "ok"}


@app.get("/devices")
async def list_devices() -> dict:
    return {"devices": sorted(settings.devices)}


@app.get("/sample")
async def sample(device: str = Query(..., description="device name from /devices")) -> dict:
    addr = resolved_devices.get(device)
    if addr is None:
        raise HTTPException(status_code=404, detail=f"unknown device {device!r}")
    try:
        data, port, latency = await pool.query(addr, QUERY_PAYLOAD, device)
    except BusyError:
        raise HTTPException(
            status_code=409,
            detail=f"device {device!r} is busy: no pool port available right now",
        )
    except PersistenceError as exc:
        # The query was not sent: its recovery state could not be saved.
        raise HTTPException(
            status_code=503,
            detail=f"cannot persist recovery state, query not sent: {exc}",
        )
    except QueryTimeoutError as exc:
        raise HTTPException(
            status_code=504,
            detail=(
                f"device {device!r} did not answer within "
                f"{settings.query_timeout_seconds}s; port {exc.port} quarantined "
                f"for this device for {exc.quarantine_seconds}s"
            ),
        )
    except OSError as exc:
        raise HTTPException(status_code=502, detail=f"failed to query device {device!r}: {exc}")
    text = data.decode("ascii", "replace").strip()
    try:
        temperature = float(text)
    except ValueError:
        raise HTTPException(
            status_code=502, detail=f"unparseable reply from device {device!r}: {text!r}"
        )
    return {
        "device": device,
        "temperature": temperature,
        "unit": "celsius",
        "port": port,
        "latency_ms": round(latency * 1000, 2),
    }


@app.get("/pool")
async def pool_state() -> dict:
    """Debug view of the port pool: in-flight pairs, quarantines, counters."""

    def name_of(addr: tuple[str, int]) -> str:
        return name_by_addr.get(addr, f"{addr[0]}:{addr[1]}")

    return {
        "query_timeout_seconds": settings.query_timeout_seconds,
        "quarantine_seconds": settings.quarantine_seconds,
        "state": {
            "path": journal.path,
            "available": journal.available,
            "error": journal.error,
            "recovered_at_startup": [
                {
                    "port": item.port,
                    "device": name_of(item.address)
                    if item.device_name is None
                    else item.device_name,
                    "until": item.until,
                    "source": item.source,
                }
                for item in pool.recovery.quarantines
            ],
        },
        "ports": pool.snapshot(name_of),
    }
