import json
import logging
import math
import os
from datetime import datetime, timezone
from typing import Any

from kafka import KafkaConsumer
from kafka.errors import KafkaError
import psycopg

from skynav.db import connect_with_retry
from skynav.ingestion.kafka_publish import ADSB_TOPIC, WEATHER_TOPIC


LOGGER = logging.getLogger("skynav.ingestion.worker")
TOPICS = (ADSB_TOPIC, WEATHER_TOPIC)


def persist_event(connection: psycopg.Connection[Any], topic: str, event: Any) -> None:
    if not isinstance(event, dict) or event.get("schema_version") != 1:
        raise ValueError("Kafka message must be a version 1 event object")

    if topic == ADSB_TOPIC and event.get("event_type") == "adsb.state.v1":
        _persist_adsb(connection, event)
        return
    if topic == WEATHER_TOPIC and event.get("event_type") == "weather.hourly.v1":
        _persist_weather(connection, event)
        return
    raise ValueError(f"Unexpected event type {event.get('event_type')!r} on {topic}")


def _persist_adsb(connection: psycopg.Connection[Any], event: dict[str, Any]) -> None:
    state = event.get("state")
    if not isinstance(state, dict):
        raise ValueError("ADS-B event is missing its state")
    source = event.get("source")
    if source not in ("opensky", "adsb_lol"):
        raise ValueError(f"Unsupported ADS-B source {source!r}")
    icao24 = state.get("icao24")
    if not isinstance(icao24, str) or len(icao24) != 6:
        raise ValueError("ADS-B event has an invalid ICAO24 address")
    latitude = _required_number(state, "latitude")
    longitude = _required_number(state, "longitude")
    if not -90 <= latitude <= 90 or not -180 <= longitude <= 180:
        raise ValueError("ADS-B event coordinates are outside WGS84 bounds")
    observed_at = _unix_datetime(state.get("observed_at_unix"), "observed_at_unix")
    snapshot_at = _unix_datetime(state.get("snapshot_at_unix"), "snapshot_at_unix")

    connection.execute(
        """
        INSERT INTO adsb_state (
            icao24, source, callsign, aircraft_type, observed_at, snapshot_at,
            latitude, longitude, geom, baro_altitude_m, geo_altitude_m,
            on_ground, velocity_mps, heading_deg, vertical_rate_mps,
            position_source
        ) VALUES (
            %s, %s, %s, %s, %s, %s, %s, %s,
            ST_SetSRID(ST_MakePoint(%s, %s), 4326),
            %s, %s, %s, %s, %s, %s, %s
        )
        ON CONFLICT (icao24, observed_at) DO NOTHING
        """,
        (
            icao24.lower(),
            source,
            _optional_text(state, "callsign"),
            _optional_text(state, "aircraft_type"),
            observed_at,
            snapshot_at,
            latitude,
            longitude,
            longitude,
            latitude,
            _optional_number(state, "baro_altitude_m"),
            _optional_number(state, "geo_altitude_m"),
            state.get("on_ground") if isinstance(state.get("on_ground"), bool) else None,
            _optional_number(state, "velocity_mps"),
            _optional_number(state, "heading_deg"),
            _optional_number(state, "vertical_rate_mps"),
            state.get("position_source")
            if isinstance(state.get("position_source"), int)
            else None,
        ),
    )


def _persist_weather(connection: psycopg.Connection[Any], event: dict[str, Any]) -> None:
    if event.get("source") != "open_meteo" or event.get("model") not in (
        "era5",
        "forecast",
    ):
        raise ValueError("Weather event must identify an Open-Meteo model")
    grid_latitude = _required_number(event, "grid_latitude")
    grid_longitude = _required_number(event, "grid_longitude")
    requested_latitude = _required_number(event, "requested_latitude")
    requested_longitude = _required_number(event, "requested_longitude")
    _validate_coordinates(grid_latitude, grid_longitude)
    _validate_coordinates(requested_latitude, requested_longitude)
    observed_at = _unix_datetime(event.get("observed_at_unix"), "observed_at_unix")

    connection.execute(
        """
        INSERT INTO weather_sample (
            source, model, observed_at, requested_latitude, requested_longitude,
            grid_latitude, grid_longitude, temperature_2m_c,
            wind_speed_100m_ms, wind_direction_100m_deg
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (
            source, model, requested_latitude, requested_longitude, observed_at
        )
        DO NOTHING
        """,
        (
            "open_meteo",
            event["model"],
            observed_at,
            requested_latitude,
            requested_longitude,
            grid_latitude,
            grid_longitude,
            _optional_number(event, "temperature_2m_c"),
            _optional_number(event, "wind_speed_100m_ms"),
            _optional_number(event, "wind_direction_100m_deg"),
        ),
    )


def _required_number(event: dict[str, Any], key: str) -> float:
    value = event.get(key)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{key} must be a number")
    result = float(value)
    if not math.isfinite(result):
        raise ValueError(f"{key} must be finite")
    return result


def _optional_number(event: dict[str, Any], key: str) -> float | None:
    value = event.get(key)
    if value is None:
        return None
    return _required_number(event, key)


def _optional_text(event: dict[str, Any], key: str) -> str | None:
    value = event.get(key)
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"{key} must be a string")
    return value.strip() or None


def _unix_datetime(value: Any, label: str) -> datetime:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{label} must be a Unix timestamp")
    if not math.isfinite(value):
        raise ValueError(f"{label} must be finite")
    return datetime.fromtimestamp(value, tz=timezone.utc)


def _validate_coordinates(latitude: float, longitude: float) -> None:
    if not -90 <= latitude <= 90 or not -180 <= longitude <= 180:
        raise ValueError("coordinates are outside WGS84 bounds")


def run() -> None:
    consumer = KafkaConsumer(
        bootstrap_servers=os.environ.get(
            "KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092"
        ).split(","),
        group_id="skynav-ingestion-v1",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=None,
    )
    consumer.subscribe(TOPICS)
    LOGGER.info("Consuming Kafka topics: %s", ", ".join(TOPICS))
    try:
        with connect_with_retry() as connection:
            connection.autocommit = True
            while True:
                batches = consumer.poll(timeout_ms=1000, max_records=100)
                if not batches:
                    continue
                for topic_partition, messages in batches.items():
                    for message in messages:
                        try:
                            event = json.loads(message.value.decode("utf-8"))
                            with connection.transaction():
                                persist_event(connection, topic_partition.topic, event)
                        except (
                            UnicodeDecodeError,
                            json.JSONDecodeError,
                            ValueError,
                            TypeError,
                            psycopg.Error,
                        ):
                            LOGGER.exception(
                                "Failed to persist Kafka record from %s at offset %s",
                                topic_partition.topic,
                                message.offset,
                            )
                            raise
                consumer.commit()
    finally:
        consumer.close()


if __name__ == "__main__":
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    try:
        run()
    except KafkaError:
        LOGGER.exception("Kafka ingestion worker stopped")
        raise
