"""Durable recovery journal for in-flight queries and quarantine deadlines.

The legacy thermostats send a single, untagged reply, so a ``(local port,
device address)`` pair may only be reused once the pair is provably quiet.
If the API process dies while queries are still in flight, those replies may
arrive after the restart -- on the very same ports that are about to be used
again.  To keep them from being mistaken for answers to fresh queries, every
query is written to a journal *before* the datagram is sent, and every
quarantine deadline is written with an absolute wall-clock timestamp.

On startup the journal is replayed:

* a ``start`` without a later ``done``/``quarantine`` means the query was
  never confirmed to have finished -- the pair is quarantined starting at
  recovery time for the configured quarantine duration;
* a ``quarantine`` keeps its original absolute deadline, so time spent with
  the service down counts against it.

All file I/O runs in a worker thread (``asyncio.to_thread``) so a slow
``fsync`` never stalls the event loop: queries that were already sent keep
receiving their replies and keep their original timeout.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from dataclasses import dataclass, field

Address = tuple[str, int]

log = logging.getLogger("coldstore.state")

JOURNAL_NAME = "query-journal.jsonl"


class PersistenceError(RuntimeError):
    """Recovery state could not be durably saved, so nothing may be sent."""


@dataclass(frozen=True)
class RecoveredQuarantine:
    port: int
    address: Address
    device_name: str | None
    until: float          # absolute wall-clock time (time.time())
    source: str           # "recovery" (unconfirmed query) or "timeout"


@dataclass
class RecoveryReport:
    quarantines: list[RecoveredQuarantine] = field(default_factory=list)
    loaded: bool = True
    error: str | None = None


def _encode_address(address: Address) -> str:
    return f"{address[0]}:{address[1]}"


def _decode_address(raw: object) -> Address:
    host, sep, port_s = str(raw).rpartition(":")
    if not sep or not host:
        raise ValueError(f"invalid address: {raw!r}")
    return host, int(port_s)


def _fsync_dir(directory: str) -> None:
    """Persist a directory entry (rename/create) where the OS supports it."""
    try:
        fd = os.open(directory, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


@dataclass
class _PairState:
    in_flight: dict | None = None
    until: float = 0.0
    device_name: str | None = None
    source: str = "timeout"


class RecoveryJournal:
    """Append-only journal of query starts, completions and quarantines."""

    def __init__(self, directory: str | os.PathLike[str]) -> None:
        self._dir = os.fspath(directory)
        self._path = os.path.join(self._dir, JOURNAL_NAME)
        self._lock = asyncio.Lock()
        self._available = False
        self._error: str | None = None

    @property
    def path(self) -> str:
        return self._path

    @property
    def directory(self) -> str:
        return self._dir

    @property
    def available(self) -> bool:
        return self._available

    @property
    def error(self) -> str | None:
        return self._error

    # -- startup ---------------------------------------------------------

    async def start(self, default_quarantine_seconds: float) -> RecoveryReport:
        """Replay the journal and compact it.

        A startup I/O failure does not crash the service, but leaves the
        journal unavailable; every subsequent :meth:`record_start` then
        raises :class:`PersistenceError`, so ``/sample`` fails before any
        packet is sent (we cannot know what the old process left in flight).
        """
        try:
            report = await asyncio.to_thread(
                self._start_sync, default_quarantine_seconds
            )
        except OSError as exc:
            self._available = False
            self._error = f"{type(exc).__name__}: {exc}"
            log.error("cannot load recovery journal %s: %s", self._path, self._error)
            return RecoveryReport(loaded=False, error=self._error)
        self._available = True
        self._error = None
        return report

    def _read_records(self) -> list[dict]:
        try:
            with open(self._path, "rb") as handle:
                raw = handle.read()
        except FileNotFoundError:
            return []
        records: list[dict] = []
        for line in raw.splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                record = json.loads(line)
            except (ValueError, UnicodeDecodeError):
                # A crash can leave a torn final line; skip it.
                log.warning("ignoring malformed journal line: %r", line[:120])
                continue
            if isinstance(record, dict):
                records.append(record)
        return records

    def _start_sync(self, default_quarantine_seconds: float) -> RecoveryReport:
        os.makedirs(self._dir, exist_ok=True)
        now = time.time()
        records = self._read_records()

        pairs: dict[tuple[int, Address], _PairState] = {}
        for record in records:
            self._apply_record(pairs, record)

        quarantines: list[RecoveredQuarantine] = []
        replayed: set[tuple[int, Address]] = set()
        for (port, address), state in pairs.items():
            until = state.until
            source = state.source
            if state.in_flight is not None:
                stored = state.in_flight.get("quarantine_seconds")
                try:
                    duration = float(stored) if stored is not None else default_quarantine_seconds
                except (TypeError, ValueError):
                    duration = default_quarantine_seconds
                # Isolation starts at recovery, not at the original send time.
                candidate = now + duration
                if candidate > until:
                    until = candidate
                    source = "recovery"
                # The rewritten journal below carries the resolved quarantine,
                # so a later restart does not quarantine this pair again.
                state.in_flight = None
                state.until = until
                state.source = source
                replayed.add((port, address))
            if until > now:
                quarantines.append(
                    RecoveredQuarantine(
                        port=port,
                        address=address,
                        device_name=state.device_name,
                        until=until,
                        source=source,
                    )
                )

        if not self._compact_sync(quarantines):
            # Rewriting the journal failed (e.g. read-only or full volume):
            # append the resolved quarantines instead.  Replaying a
            # `quarantine` after its dangling `start` keeps the pair frozen
            # on the next restart and, crucially, does not restart the
            # quarantine clock again.
            for item in quarantines:
                try:
                    self._append_sync(
                        {
                            "op": "quarantine",
                            "port": item.port,
                            "address": _encode_address(item.address),
                            "until": item.until,
                            "source": item.source,
                            "device_name": item.device_name,
                            "at": now,
                        }
                    )
                except OSError as exc:
                    # The in-memory quarantine still protects this run.
                    log.warning("cannot persist recovered quarantine: %s", exc)
                    break
        log.info(
            "recovery journal %s: %d recovered quarantine(s), %d from unconfirmed queries",
            self._path,
            len(quarantines),
            len(replayed),
        )
        return RecoveryReport(quarantines=quarantines)

    def _apply_record(
        self, pairs: dict[tuple[int, Address], _PairState], record: dict
    ) -> None:
        try:
            port = int(record["port"])
            address = _decode_address(record["address"])
        except (KeyError, TypeError, ValueError):
            return
        state = pairs.setdefault((port, address), _PairState())
        name = record.get("device_name")
        if isinstance(name, str):
            state.device_name = name
        op = record.get("op")
        if op == "start":
            state.in_flight = record
        elif op == "done":
            state.in_flight = None
        elif op == "quarantine":
            state.in_flight = None
            try:
                until = float(record.get("until", 0.0))
            except (TypeError, ValueError):
                until = 0.0
            if until > state.until:
                state.until = until
                state.source = str(record.get("source") or "timeout")

    def _compact_sync(self, quarantines: list[RecoveredQuarantine]) -> bool:
        """Rewrite the journal with just the still-relevant quarantines.

        Returns False if the rewrite failed; the caller then falls back to
        appending the resolved records, so a later replay stays correct.
        """
        tmp_path = self._path + ".tmp"
        try:
            with open(tmp_path, "wb") as handle:
                for item in quarantines:
                    record = {
                        "op": "quarantine",
                        "port": item.port,
                        "address": _encode_address(item.address),
                        "until": item.until,
                        "source": item.source,
                        "device_name": item.device_name,
                    }
                    handle.write(
                        json.dumps(record, separators=(",", ":")).encode("ascii") + b"\n"
                    )
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, self._path)
            _fsync_dir(self._dir)
            return True
        except OSError as exc:
            log.warning("could not compact recovery journal %s: %s", self._path, exc)
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
            return False

    # -- runtime ---------------------------------------------------------

    def _append_sync(self, record: dict, durable: bool = True) -> None:
        line = json.dumps(record, separators=(",", ":")).encode("ascii") + b"\n"
        # Open per append so permission/space problems are detected now, not
        # silently buffered by an already-open descriptor.
        created = not os.path.exists(self._path)
        fd = os.open(self._path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
        try:
            view = memoryview(line)
            while view:
                written = os.write(fd, view)
                view = view[written:]
            if durable:
                os.fsync(fd)
            else:
                # `done` is advisory (see record_done); don't pay a full fsync.
                sync = getattr(os, "fdatasync", None) or os.fsync
                sync(fd)
        finally:
            os.close(fd)
        if created:
            # Make the new journal file's directory entry durable as well, so
            # a crash cannot leave the first `start` record unreachable.
            _fsync_dir(self._dir)

    async def _append(self, record: dict, durable: bool = True) -> None:
        if not self._available:
            raise PersistenceError(
                self._error or f"recovery journal {self._path} is unavailable"
            )
        async with self._lock:
            if not self._available:
                raise PersistenceError(
                    self._error or f"recovery journal {self._path} is unavailable"
                )
            try:
                await asyncio.to_thread(self._append_sync, record, durable)
            except OSError as exc:
                self._error = f"{type(exc).__name__}: {exc}"
                self._available = False
                raise PersistenceError(
                    f"cannot write recovery journal {self._path}: {self._error}"
                ) from exc

    async def record_start(
        self,
        port: int,
        address: Address,
        device_name: str | None,
        quarantine_seconds: float,
    ) -> None:
        await self._append(
            {
                "op": "start",
                "port": port,
                "address": _encode_address(address),
                "device_name": device_name,
                "at": time.time(),
                "quarantine_seconds": quarantine_seconds,
            }
        )

    async def record_done(self, port: int, address: Address) -> None:
        # A `done` only *removes* a quarantine on replay; losing it merely
        # quarantines the pair conservatively, so it does not need the full
        # fsync of a `start` record.  It stays ordered after the `start`.
        await self._append(
            {
                "op": "done",
                "port": port,
                "address": _encode_address(address),
                "at": time.time(),
            },
            durable=False,
        )

    async def record_quarantine(
        self,
        port: int,
        address: Address,
        until: float,
        source: str = "timeout",
        device_name: str | None = None,
    ) -> None:
        await self._append(
            {
                "op": "quarantine",
                "port": port,
                "address": _encode_address(address),
                "until": until,
                "source": source,
                "device_name": device_name,
                "at": time.time(),
            }
        )
