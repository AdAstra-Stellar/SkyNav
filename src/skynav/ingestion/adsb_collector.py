import logging
import math
import os
import time

import httpx

from skynav.ingestion.api_clients import AdsbLolClient, RateLimitError
from skynav.ingestion.kafka_publish import ADSB_TOPIC, publish_events


LOGGER = logging.getLogger("skynav.ingestion.adsb_collector")
AREA_RADIUS_NM = 100
DEFAULT_POLL_SECONDS = 240
ADSB_AREAS = (
    ("Medan", 3.595, 98.672),
    ("Jakarta", -6.175, 106.827),
    ("Surabaya", -7.257, 112.752),
    ("Pontianak", -0.026, 109.342),
    ("Makassar", -5.147, 119.432),
    ("Jayapura", -2.533, 140.718),
)


def area_for_cycle(index: int) -> tuple[str, float, float]:
    if index < 0:
        raise ValueError("cycle index must be non-negative")
    return ADSB_AREAS[index % len(ADSB_AREAS)]


def _poll_interval() -> float:
    value = float(os.environ.get("ADSB_POLL_SECONDS", DEFAULT_POLL_SECONDS))
    if not math.isfinite(value) or value < 60:
        raise ValueError("ADSB_POLL_SECONDS must be at least 60 seconds")
    return value


def run() -> None:
    interval = _poll_interval()
    cycle_index = 0
    with AdsbLolClient(os.environ.get("ADSB_LOL_API_KEY")) as client:
        while True:
            started_at = time.monotonic()
            area_name, latitude, longitude = area_for_cycle(cycle_index)
            LOGGER.info(
                "Collecting adsb.lol positions around %s (%.3f, %.3f) within %s NM every %s seconds",
                area_name,
                latitude,
                longitude,
                AREA_RADIUS_NM,
                interval,
            )
            try:
                batch = client.fetch_snapshot(
                    latitude,
                    longitude,
                    AREA_RADIUS_NM,
                )
                count = publish_events(ADSB_TOPIC, batch.events)
                LOGGER.info(
                    "Published %s aircraft positions for %s; skipped %s without positions",
                    count,
                    area_name,
                    batch.skipped_without_position,
                )
            except RateLimitError as error:
                delay = max(interval, error.retry_after or interval)
                LOGGER.warning("%s; retrying in %s seconds", error, delay)
                time.sleep(max(delay - (time.monotonic() - started_at), 1))
                cycle_index = (cycle_index + 1) % len(ADSB_AREAS)
                continue
            except httpx.HTTPError:
                LOGGER.exception("adsb.lol request failed")
            cycle_index = (cycle_index + 1) % len(ADSB_AREAS)
            time.sleep(max(interval - (time.monotonic() - started_at), 1))


if __name__ == "__main__":
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    run()
