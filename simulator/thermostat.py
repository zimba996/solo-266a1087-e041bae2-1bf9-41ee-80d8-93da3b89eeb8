"""Simulated legacy cold-store thermostat (UDP).

Behaviour mimics the real old controllers:
  * any non-control datagram is treated as a temperature query;
  * the reply is a single datagram holding only the temperature, e.g. "-18.42"
    -- no request id, no framing;
  * the reply is sent after a configurable delay (with optional jitter).

Control commands (sent to the same UDP socket, e.g. for tests):
  * "SET_DELAY <seconds>"  -> replies "OK" and changes the response delay
  * "GET_DELAY"            -> replies with the current delay in seconds
  * "PING"                 -> replies "PONG"

Configuration via environment:
  LISTEN_HOST               (default 0.0.0.0)
  LISTEN_PORT               (default 9101)
  RESPONSE_DELAY_SECONDS    (default 0.2)
  RESPONSE_JITTER_SECONDS   (default 0.0; extra uniform random delay 0..jitter)
  TEMP_BASE                 (default -18.0)
  TEMP_VAR                  (default 0.5; reading = base +/- var)
"""
from __future__ import annotations

import asyncio
import os
import random


def _env_float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


class Thermostat(asyncio.DatagramProtocol):
    def __init__(self) -> None:
        self.delay = _env_float("RESPONSE_DELAY_SECONDS", 0.2)
        self.jitter = _env_float("RESPONSE_JITTER_SECONDS", 0.0)
        self.temp_base = _env_float("TEMP_BASE", -18.0)
        self.temp_var = _env_float("TEMP_VAR", 0.5)
        self.transport: asyncio.DatagramTransport | None = None

    def connection_made(self, transport) -> None:  # noqa: ANN001 - asyncio API
        self.transport = transport

    def datagram_received(self, data: bytes, addr) -> None:  # noqa: ANN001 - asyncio API
        assert self.transport is not None
        msg = data.decode("ascii", "replace").strip()
        upper = msg.upper().replace(":", " ")

        if upper.startswith("SET_DELAY"):
            parts = upper.split()
            try:
                self.delay = max(0.0, float(parts[1]))
            except (IndexError, ValueError):
                self.transport.sendto(b"ERR", addr)
                return
            print(f"[thermostat] response delay set to {self.delay:.3f}s", flush=True)
            self.transport.sendto(b"OK", addr)
            return
        if upper.startswith("GET_DELAY"):
            self.transport.sendto(f"{self.delay:.3f}".encode(), addr)
            return
        if upper.startswith("PING"):
            self.transport.sendto(b"PONG", addr)
            return

        # Temperature query: answer with a bare number after the delay.
        delay = self.delay
        if self.jitter > 0:
            delay += random.uniform(0.0, self.jitter)
        reading = self.temp_base + random.uniform(-self.temp_var, self.temp_var)
        payload = f"{reading:.2f}".encode()
        if delay <= 0:
            self.transport.sendto(payload, addr)
        else:
            asyncio.get_running_loop().call_later(delay, self._send, payload, addr)

    def _send(self, payload: bytes, addr) -> None:  # noqa: ANN001
        if self.transport is not None and not self.transport.is_closing():
            self.transport.sendto(payload, addr)


async def _serve() -> None:
    host = os.environ.get("LISTEN_HOST", "0.0.0.0")
    port = int(os.environ.get("LISTEN_PORT", "9101"))
    loop = asyncio.get_running_loop()
    await loop.create_datagram_endpoint(Thermostat, local_addr=(host, port))
    print(f"[thermostat] listening on {host}:{port} (udp)", flush=True)
    await asyncio.Future()  # run forever


def main() -> None:
    try:
        asyncio.run(_serve())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
