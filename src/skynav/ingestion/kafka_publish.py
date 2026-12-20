import json
import os
from typing import Any, Iterable

from kafka import KafkaProducer


ADSB_TOPIC = "skynav.adsb.state.v1"
WEATHER_TOPIC = "skynav.weather.hourly.v1"


def publish_events(topic: str, events: Iterable[dict[str, Any]]) -> int:
    producer = KafkaProducer(
        bootstrap_servers=os.environ.get(
            "KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092"
        ).split(","),
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda event: json.dumps(
            event, separators=(",", ":"), allow_nan=False
        ).encode("utf-8"),
        acks="all",
        retries=3,
    )
    count = 0
    try:
        for event in events:
            key = _event_key(event)
            producer.send(topic, key=key, value=event).get(timeout=30)
            count += 1
        producer.flush(timeout=30)
    finally:
        producer.close(timeout=30)
    return count


def _event_key(event: dict[str, Any]) -> str:
    event_type = event.get("event_type")
    if event_type == "adsb.state.v1":
        state = event.get("state")
        if not isinstance(state, dict):
            raise ValueError("ADS-B event is missing its state object")
        return f"{state['icao24']}:{state['observed_at_unix']}"
    if event_type == "weather.hourly.v1":
        return (
            f"{event['model']}:{event['grid_latitude']}:"
            f"{event['grid_longitude']}:{event['observed_at_unix']}"
        )
    raise ValueError(f"Unsupported Kafka event type: {event_type!r}")
