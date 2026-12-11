"""Scan-event contract and generator.

One row per physical scan of a package. This is the grain everything else is
derived from, and it is deliberately append-only: a correction arrives as a
later scan with a higher ``source_lsn``, never as an edit.

Scan types follow the real shape of a last-mile network:

    INDUCT     package arrives at the delivery station
    SORT       assigned to a route
    LOAD       loaded onto a vehicle
    OUT        route departs the station
    ATTEMPT    delivery attempted at a stop (success true/false)
    RETURN     package returns to station undelivered

A delivery is on time when the first successful ATTEMPT happens at or before
``promised_ts``. Everything in the marts reduces to that sentence.
"""
from __future__ import annotations

import json
import random
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from typing import Iterator

SCAN_TYPES = ("INDUCT", "SORT", "LOAD", "OUT", "ATTEMPT", "RETURN")
FAILURE_REASONS = ("ACCESS_ISSUE", "CUSTOMER_UNAVAILABLE", "BUSINESS_CLOSED", "WEATHER", "DAMAGED")
STATIONS = ("DWA5", "DSE2", "DBE7", "DPO1")


@dataclass(frozen=True)
class ScanEvent:
    event_id: str
    event_ts: str
    ingested_ts: str
    scan_type: str
    package_id: str
    shipment_id: str
    route_id: str
    stop_id: str
    driver_id: str
    station_code: str
    dsp_id: str
    promised_ts: str
    attempt_number: int
    success: bool
    failure_reason: str
    lat: float
    lon: float
    source_lsn: int

    def to_json(self) -> str:
        # Firehose's OpenX JSON deserializer wants one object per record with no
        # trailing newline inside the record itself.
        return json.dumps(asdict(self), separators=(",", ":"))


def _iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def generate_day(
    *,
    packages: int = 5_000,
    routes: int = 40,
    seed: int = 42,
    day: datetime | None = None,
    late_fraction: float = 0.04,
    duplicate_fraction: float = 0.02,
) -> Iterator[ScanEvent]:
    """Yield a day of scans for ``packages`` packages across ``routes`` routes.

    Two kinds of mess are injected on purpose, because handling them is the
    whole point of the curation job:

    ``late_fraction``       scans emitted with an ``event_ts`` hours behind the
                            wall clock, so they land in a partition that has
                            already been curated once. Delivery promises vary
                            by package (6, 8 or 10 hours after induct), so the
                            late tail is real rather than cosmetic.
    ``duplicate_fraction``  the same logical scan re-sent with a *lower*
                            ``source_lsn``, as an at-least-once producer would.
    """
    rng = random.Random(seed)
    day = (day or datetime.now(timezone.utc)).replace(hour=10, minute=0, second=0, microsecond=0)
    lsn = 0

    for p in range(packages):
        package_id = f"PKG{p:08d}"
        shipment_id = f"SHP{p // 3:08d}"
        route_id = f"RT{rng.randrange(routes):04d}"
        driver_id = f"DRV{rng.randrange(max(1, routes // 2)):04d}"
        station = rng.choice(STATIONS)
        dsp_id = f"DSP{rng.randrange(6):02d}"
        promised = day + timedelta(hours=rng.choice((6, 8, 10)))
        cursor = day + timedelta(minutes=rng.randrange(0, 90))
        lat, lon = 47.60 + rng.random() * 0.25, -122.33 + rng.random() * 0.25

        def emit(scan_type: str, ts: datetime, *, attempt: int = 0,
                 success: bool = False, reason: str = "", lsn_override: int | None = None) -> ScanEvent:
            nonlocal lsn
            lsn += 1
            return ScanEvent(
                event_id=str(uuid.UUID(int=rng.getrandbits(128))),
                event_ts=_iso(ts),
                ingested_ts=_iso(datetime.now(timezone.utc)),
                scan_type=scan_type,
                package_id=package_id,
                shipment_id=shipment_id,
                route_id=route_id,
                stop_id=f"{route_id}-S{(p % 180):03d}",
                driver_id=driver_id,
                station_code=station,
                dsp_id=dsp_id,
                promised_ts=_iso(promised),
                attempt_number=attempt,
                success=success,
                failure_reason=reason,
                lat=lat,
                lon=lon,
                source_lsn=lsn_override if lsn_override is not None else lsn,
            )

        for scan_type in ("INDUCT", "SORT", "LOAD", "OUT"):
            cursor += timedelta(minutes=rng.randrange(5, 40))
            yield emit(scan_type, cursor)

        # Most packages deliver on the first attempt; the tail is what the
        # attempts-per-package and concession metrics are built to surface.
        attempts = 1 if rng.random() < 0.88 else rng.choice((2, 2, 3))
        delivered = False
        for attempt in range(1, attempts + 1):
            cursor += timedelta(minutes=rng.randrange(20, 240))
            success = attempt == attempts and rng.random() < 0.94
            event = emit(
                "ATTEMPT",
                cursor - (timedelta(hours=rng.randrange(2, 6)) if rng.random() < late_fraction else timedelta()),
                attempt=attempt,
                success=success,
                reason="" if success else rng.choice(FAILURE_REASONS),
            )
            yield event
            # At-least-once redelivery: same event_id, older LSN. The MERGE must
            # keep the first copy and ignore this one.
            if rng.random() < duplicate_fraction:
                yield ScanEvent(**{**asdict(event), "source_lsn": max(0, event.source_lsn - 1),
                                   "ingested_ts": _iso(datetime.now(timezone.utc))})
            delivered = delivered or success

        if not delivered:
            cursor += timedelta(hours=1)
            yield emit("RETURN", cursor)
