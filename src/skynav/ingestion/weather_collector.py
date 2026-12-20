import logging
import math
import os
import time
from datetime import datetime, timezone
from typing import Any

import httpx

from skynav.ingestion.api_clients import DataApiError, OpenMeteoClient
from skynav.ingestion.kafka_publish import WEATHER_TOPIC, publish_events


LOGGER = logging.getLogger("skynav.ingestion.weather_collector")
WEATHER_LOCATIONS = (
    (3.595, 98.672),
    (-6.175, 106.827),
    (-7.257, 112.752),
    (-0.026, 109.342),
    (-5.147, 119.432),
    (-8.650, 115.216),
    (-2.533, 140.718),
)
DEFAULT_POLL_SECONDS = 1800


def _poll_interval() -> float:
    value = float(os.environ.get("WEATHER_POLL_SECONDS", DEFAULT_POLL_SECONDS))
    if not math.isfinite(value) or value < 300:
        raise ValueError("WEATHER_POLL_SECONDS must be at least 300 seconds")
    return value


def collect_once(
    client: OpenMeteoClient,
    as_of: datetime,
) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    for latitude, longitude in WEATHER_LOCATIONS:
        events.append(client.fetch_latest_forecast_hourly(latitude, longitude, as_of))
    return events


def run() -> None:
    interval = _poll_interval()
    with OpenMeteoClient() as client:
        LOGGER.info(
            "Collecting independent hourly weather samples for %s Indonesia-area grid points every %s seconds",
            len(WEATHER_LOCATIONS),
            interval,
        )
        while True:
            started_at = time.monotonic()
            try:
                events = collect_once(client, datetime.now(timezone.utc))
                count = publish_events(WEATHER_TOPIC, events)
                LOGGER.info("Published %s hourly forecast samples", count)
            except (DataApiError, httpx.HTTPError):
                LOGGER.exception("Open-Meteo weather collection failed")
            time.sleep(max(interval - (time.monotonic() - started_at), 1))


if __name__ == "__main__":
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    run()
