import logging
import os
from datetime import datetime, timedelta, timezone
from typing import Any

from skynav.ingestion.api_clients import OpenMeteoClient, OpenSkyClient
from skynav.ingestion.kafka_publish import (
    ADSB_TOPIC,
    WEATHER_TOPIC,
    publish_events,
)


LOGGER = logging.getLogger("skynav.ingestion.bootstrap")
INDONESIA_BBOX = (-11.0, 95.0, 6.0, 141.0)
WEATHER_LOCATIONS = (
    (0.5, 101.5),
    (-7.0, 110.0),
    (0.0, 114.5),
    (-2.0, 122.0),
    (-9.0, 120.5),
    (-4.0, 132.0),
    (-6.2, 106.8),
)
WEATHER_ARCHIVE_DELAY_DAYS = 5
WEATHER_PERIOD_DAYS = 7


def _weather_date_range(now: datetime) -> tuple[str, str]:
    end_date = now.date() - timedelta(days=WEATHER_ARCHIVE_DELAY_DAYS)
    start_date = end_date - timedelta(days=WEATHER_PERIOD_DAYS - 1)
    return start_date.isoformat(), end_date.isoformat()


def run(now: datetime | None = None) -> None:
    current_time = now or datetime.now(timezone.utc)
    if current_time.tzinfo is None or current_time.utcoffset() is None:
        raise ValueError("bootstrap time must include a timezone")
    current_time = current_time.astimezone(timezone.utc)
    start_date, end_date = _weather_date_range(current_time)

    weather_events: list[dict[str, Any]] = []
    with OpenMeteoClient() as client:
        for latitude, longitude in WEATHER_LOCATIONS:
            weather_events.extend(
                client.fetch_hourly(latitude, longitude, start_date, end_date)
            )
    weather_count = publish_events(WEATHER_TOPIC, weather_events)
    LOGGER.info(
        "Published %s ERA5 records for %s locations (%s through %s)",
        weather_count,
        len(WEATHER_LOCATIONS),
        start_date,
        end_date,
    )

    client_id = os.environ.get("OPEN_SKY_CLIENT_ID")
    client_secret = os.environ.get("OPEN_SKY_CLIENT_SECRET")
    if not client_id or not client_secret:
        LOGGER.warning(
            "Skipping OpenSky bootstrap; OPEN_SKY_CLIENT_ID and "
            "OPEN_SKY_CLIENT_SECRET are required"
        )
        return

    snapshot_time = current_time - timedelta(minutes=2)
    with OpenSkyClient(client_id, client_secret) as client:
        batch = client.fetch_snapshot(snapshot_time, INDONESIA_BBOX)
    adsb_count = publish_events(ADSB_TOPIC, batch.events)
    LOGGER.info(
        "Published %s ADS-B state vectors; skipped %s without positions",
        adsb_count,
        batch.skipped_without_position,
    )


if __name__ == "__main__":
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    run()
