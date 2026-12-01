#!/usr/bin/env python3
"""End-to-end smoke test for the temperature sampling service.

Runs against a live deployment (docker compose up, or a locally started
uvicorn + two simulators).  Uses only the standard library.

Env vars:
  API_BASE         default http://127.0.0.1:8000
  DEVICE1          default thermostat-1
  DEVICE2          default thermostat-2
  DEVICE1_CONTROL  host:port of device 1's UDP socket (default 127.0.0.1:9101)
  POOL_SIZE        expected pool size (default 5)
  RESTART_CMD      optional shell command that restarts the api service
                   (e.g. "docker compose restart api"); the crash-recovery
                   checks only run when it is set.
"""
from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

API_BASE = os.environ.get("API_BASE", "http://127.0.0.1:8000").rstrip("/")
DEVICE1 = os.environ.get("DEVICE1", "thermostat-1")
DEVICE2 = os.environ.get("DEVICE2", "thermostat-2")
_ctrl = os.environ.get("DEVICE1_CONTROL", "127.0.0.1:9101")
CONTROL1 = (_ctrl.rpartition(":")[0], int(_ctrl.rpartition(":")[2]))
POOL_SIZE = int(os.environ.get("POOL_SIZE", "5"))
RESTART_CMD = os.environ.get("RESTART_CMD", "").strip()

failures: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f"  ({detail})" if detail else ""))
    if not ok:
        failures.append(name)


def http_get(path: str) -> tuple[int, dict]:
    try:
        with urllib.request.urlopen(API_BASE + path, timeout=15) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read())


def set_delay(seconds: float) -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.settimeout(3)
        sock.sendto(f"SET_DELAY {seconds}".encode(), CONTROL1)
        data, _ = sock.recvfrom(64)
        assert data == b"OK", f"SET_DELAY rejected: {data!r}"


def quarantined_ports(device: str) -> set[int]:
    _, body = http_get("/pool")
    return {
        p["port"]
        for p in body["ports"]
        for q in p["quarantined"]
        if q["device"] == device
    }


def dropped_total() -> int:
    _, body = http_get("/pool")
    return sum(p["dropped_datagrams"] for p in body["ports"])


def quarantine_sources(device: str) -> dict[int, str]:
    _, body = http_get("/pool")
    return {
        p["port"]: q["source"]
        for p in body["ports"]
        for q in p["quarantined"]
        if q["device"] == device
    }


def wait_healthy(timeout: float = 60.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            status, _ = http_get("/healthz")
            if status == 200:
                return True
        except (urllib.error.URLError, ConnectionError, TimeoutError):
            pass
        time.sleep(0.5)
    return False


def main() -> int:
    # 1. health + basic sampling
    status, _ = http_get("/healthz")
    check("health endpoint", status == 200)

    status, body = http_get(f"/sample?device={DEVICE1}")
    check("sample device 1", status == 200 and isinstance(body.get("temperature"), float), f"{status} {body}")
    status, body = http_get(f"/sample?device={DEVICE2}")
    check("sample device 2", status == 200 and isinstance(body.get("temperature"), float), f"{status} {body}")

    status, _ = http_get("/sample?device=nope")
    check("unknown device -> 404", status == 404)

    # 2. concurrency: POOL_SIZE parallel queries to one device succeed, the rest get 409
    n = POOL_SIZE * 2
    barrier = threading.Barrier(n)
    results: list[int] = []

    def hit() -> None:
        barrier.wait()
        status, _ = http_get(f"/sample?device={DEVICE1}")
        results.append(status)

    threads = [threading.Thread(target=hit) for _ in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    ok_count = results.count(200)
    busy_count = results.count(409)
    check(
        "same-device concurrency limited by pool",
        ok_count == POOL_SIZE and busy_count == n - POOL_SIZE,
        f"{ok_count}x200 {busy_count}x409 out of {n}",
    )

    # 3. timeout -> quarantine
    set_delay(5.0)  # device now answers slower than the query timeout
    status, body = http_get(f"/sample?device={DEVICE1}")
    check("slow device -> 504", status == 504, f"{status} {body}")
    frozen = quarantined_ports(DEVICE1)
    check("quarantine recorded for timed-out (port, device)", len(frozen) == 1, f"ports={frozen}")

    # other device unaffected, may use any port including the quarantined one
    status, body = http_get(f"/sample?device={DEVICE2}")
    check("other device still served during quarantine", status == 200, f"{status} {body}")

    # 4. device 1 must not reuse the quarantined port while frozen
    set_delay(0.2)  # restore normal delay; the pending slow reply stays slow
    status, body = http_get(f"/sample?device={DEVICE1}")
    check(
        "device served from a different port during quarantine",
        status == 200 and body.get("port") not in frozen,
        f"{status} {body} frozen={frozen}",
    )

    # 5. the late reply to the timed-out query arrives during quarantine and is dropped
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline and dropped_total() == 0:
        time.sleep(0.2)
    check("late reply discarded during quarantine", dropped_total() >= 1, f"dropped={dropped_total()}")

    # 6. after the quarantine expires the device is fully usable again
    _, pool_body = http_get("/pool")
    quarantine_seconds = float(pool_body["quarantine_seconds"])
    deadline = time.monotonic() + quarantine_seconds + 5
    while time.monotonic() < deadline and quarantined_ports(DEVICE1):
        time.sleep(0.5)
    check("quarantine expires", not quarantined_ports(DEVICE1))
    status, body = http_get(f"/sample?device={DEVICE1}")
    check("device samples normally after quarantine", status == 200, f"{status} {body}")

    # 7. crash recovery (needs RESTART_CMD): kill the api while a slow query is
    #    in flight, restart it, and check the pair is quarantined from recovery.
    if RESTART_CMD:
        _, pool_body = http_get("/pool")
        quarantine_seconds = float(pool_body["quarantine_seconds"])
        set_delay(float(pool_body["query_timeout_seconds"]) + 3.0)
        err: list[Exception] = []

        def slow_sample() -> None:
            try:
                http_get(f"/sample?device={DEVICE1}")
            except Exception as exc:  # noqa: BLE001 - the service dies mid-call
                err.append(exc)

        t = threading.Thread(target=slow_sample, daemon=True)
        t.start()
        time.sleep(0.3)  # let the query be sent and journaled
        subprocess.run(RESTART_CMD, shell=True, check=True)
        t.join(timeout=10)
        check("api restarts after crash", wait_healthy(), "")
        set_delay(0.2)
        sources = quarantine_sources(DEVICE1)
        check(
            "unconfirmed query quarantined from recovery",
            "recovery" in sources.values(),
            f"sources={sources}",
        )
        recovered = {
            port for port, source in sources.items() if source == "recovery"
        }
        status, body = http_get(f"/sample?device={DEVICE1}")
        check(
            "device not served from recovered port",
            status == 200 and body.get("port") not in recovered,
            f"{status} {body} recovered={recovered}",
        )
        status, body = http_get(f"/sample?device={DEVICE2}")
        check("other device served after recovery", status == 200, f"{status} {body}")
        # wait out the recovery quarantine, then the pair is usable again
        deadline = time.monotonic() + quarantine_seconds + 5
        while time.monotonic() < deadline and quarantined_ports(DEVICE1):
            time.sleep(0.5)
        check("recovery quarantine expires", not quarantined_ports(DEVICE1))

    print()
    if failures:
        print(f"{len(failures)} check(s) FAILED")
        return 1
    print("all checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
