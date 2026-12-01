"""UDP port pool for querying legacy cold-store thermostats.

The legacy controllers answer a UDP query with a single datagram that carries
only a temperature -- there is no request id in the reply.  A response can
therefore only be matched to a request by the (local port, remote address)
pair it arrives on.  That constraint drives the three rules enforced here:

1. One local port may talk to several *different* devices at the same time
   (their replies are distinguished by source address).
2. Concurrent in-flight queries to the *same* device must use *different*
   ports (two replies from the same device on one port would be
   indistinguishable).
3. After a query times out, the device's reply may still arrive late.  For a
   configurable quarantine period the (port, device) pair is frozen: late
   datagrams from that device on that port are discarded and the port is not
   used again for that device.  Other devices keep using the port normally.

All mutable state is only touched from the event-loop thread, and no `await`
happens between checking a port and reserving it, so the check-and-reserve
sequence is atomic without locks.
"""
from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import Callable

Address = tuple[str, int]  # (ip, port)


class BusyError(Exception):
    """No pool port is currently usable for the requested device."""


class QueryTimeoutError(Exception):
    """The device did not answer within the configured timeout."""

    def __init__(self, port: int, quarantine_seconds: float) -> None:
        super().__init__(f"no reply on port {port} within timeout")
        self.port = port
        self.quarantine_seconds = quarantine_seconds


@dataclass
class _InFlight:
    future: "asyncio.Future[bytes]"
    started_at: float


class _PortProtocol(asyncio.DatagramProtocol):
    def __init__(self, port: "PoolPort") -> None:
        self._port = port

    def datagram_received(self, data: bytes, addr) -> None:  # noqa: ANN001 - asyncio API
        self._port.on_datagram(data, (addr[0], addr[1]))


class PoolPort:
    """One local UDP socket plus the bookkeeping for the (port, device) pairs using it."""

    def __init__(self, number: int) -> None:
        self.number = number
        self.transport: asyncio.DatagramTransport | None = None
        self.in_flight: dict[Address, _InFlight] = {}
        self.quarantine_until: dict[Address, float] = {}  # monotonic expiry per device
        self.matched_datagrams = 0
        self.dropped_datagrams = 0  # late (quarantined) or unsolicited datagrams

    def on_datagram(self, data: bytes, addr: Address) -> None:
        entry = self.in_flight.get(addr)
        if entry is None or entry.future.done():
            # No query is waiting for this (port, device): it is either a late
            # reply inside the quarantine window or unsolicited junk.  Drop it.
            self.dropped_datagrams += 1
            return
        self.matched_datagrams += 1
        entry.future.set_result(data)

    def quarantined(self, addr: Address, now: float) -> bool:
        expiry = self.quarantine_until.get(addr)
        if expiry is None:
            return False
        if expiry > now:
            return True
        del self.quarantine_until[addr]  # expired: pair is usable again
        return False


class DeviceQueryPool:
    def __init__(self, ports, query_timeout: float, quarantine_seconds: float) -> None:
        self._ports = [PoolPort(p) for p in ports]
        self._timeout = query_timeout
        self._quarantine = quarantine_seconds

    @property
    def port_numbers(self) -> list[int]:
        return [p.number for p in self._ports]

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        started: list[PoolPort] = []
        try:
            for port in self._ports:
                transport, _ = await loop.create_datagram_endpoint(
                    lambda p=port: _PortProtocol(p),
                    local_addr=("0.0.0.0", port.number),
                )
                port.transport = transport  # type: ignore[assignment]
                started.append(port)
        except BaseException:
            for p in started:
                if p.transport is not None:
                    p.transport.close()
            raise

    async def close(self) -> None:
        for p in self._ports:
            if p.transport is not None:
                p.transport.close()

    def _acquire(self, addr: Address) -> PoolPort:
        """Reserve (port, addr) on the first usable port. Runs synchronously in
        the event loop, so the scan-and-reserve sequence cannot race."""
        now = time.monotonic()
        for port in self._ports:
            if addr in port.in_flight:
                continue  # rule 2: same device already in flight on this port
            if port.quarantined(addr, now):
                continue  # rule 3: pair frozen after an earlier timeout
            fut: "asyncio.Future[bytes]" = asyncio.get_running_loop().create_future()
            port.in_flight[addr] = _InFlight(fut, now)
            return port
        raise BusyError(f"no pool port available for {addr[0]}:{addr[1]}")

    async def query(self, addr: Address, payload: bytes) -> tuple[bytes, int, float]:
        """Send *payload* to *addr* from a pooled port and await the reply.

        Returns (response_bytes, local_port, latency_seconds).
        Raises BusyError immediately if no port is usable for this device, and
        QueryTimeoutError (starting the quarantine) if the reply is late.
        """
        port = self._acquire(addr)
        entry = port.in_flight[addr]
        assert port.transport is not None
        try:
            port.transport.sendto(payload, addr)
        except OSError:
            port.in_flight.pop(addr, None)
            raise
        try:
            data = await asyncio.wait_for(entry.future, timeout=self._timeout)
        except asyncio.TimeoutError:
            # Start the quarantine: the late reply will be discarded and this
            # port will not serve this device again until it expires.
            port.quarantine_until[addr] = time.monotonic() + self._quarantine
            raise QueryTimeoutError(port.number, self._quarantine)
        finally:
            port.in_flight.pop(addr, None)
        return data, port.number, time.monotonic() - entry.started_at

    def snapshot(self, name_of: Callable[[Address], str]) -> list[dict]:
        now = time.monotonic()
        out = []
        for port in self._ports:
            out.append(
                {
                    "port": port.number,
                    "in_flight": [name_of(a) for a in port.in_flight],
                    "quarantined": [
                        {"device": name_of(a), "remaining_seconds": round(exp - now, 3)}
                        for a, exp in port.quarantine_until.items()
                        if exp > now
                    ],
                    "matched_datagrams": port.matched_datagrams,
                    "dropped_datagrams": port.dropped_datagrams,
                }
            )
        return out
