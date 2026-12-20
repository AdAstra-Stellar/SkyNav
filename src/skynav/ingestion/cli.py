import argparse
from datetime import datetime, timezone
import os

import httpx
from kafka.errors import KafkaError

from skynav.ingestion.api_clients import (
    DataApiError,
    OpenMeteoClient,
    OpenSkyClient,
)
from skynav.ingestion.kafka_publish import (
    ADSB_TOPIC,
    WEATHER_TOPIC,
    publish_events,
)


def _parse_datetime(value: str) -> datetime:
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as error:
        raise argparse.ArgumentTypeError(
            "use an ISO-8601 timestamp, for example 2026-12-17T21:00:00Z"
        ) from error
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise argparse.ArgumentTypeError("timestamp must include a timezone")
    return parsed.astimezone(timezone.utc)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Fetch historical data and publish it to Kafka topics."
    )
    commands = parser.add_subparsers(dest="provider", required=True)

    opensky = commands.add_parser(
        "opensky", help="fetch an authenticated OpenSky state-vector snapshot"
    )
    opensky.add_argument("--time", type=_parse_datetime, required=True)
    opensky.add_argument(
        "--bbox",
        type=float,
        nargs=4,
        metavar=("LAMIN", "LOMIN", "LAMAX", "LOMAX"),
        required=True,
    )
    opensky.add_argument("--icao24", action="append", default=[])

    weather = commands.add_parser(
        "weather", help="fetch historical hourly Open-Meteo weather"
    )
    weather.add_argument("--latitude", type=float, required=True)
    weather.add_argument("--longitude", type=float, required=True)
    weather.add_argument("--start-date", required=True)
    weather.add_argument("--end-date", required=True)
    return parser


def main() -> None:
    parser = _build_parser()
    args = parser.parse_args()
    try:
        if args.provider == "opensky":
            with OpenSkyClient(
                os.environ.get("OPEN_SKY_CLIENT_ID"),
                os.environ.get("OPEN_SKY_CLIENT_SECRET"),
            ) as client:
                batch = client.fetch_snapshot(
                    args.time, tuple(args.bbox), tuple(args.icao24)
                )
            count = publish_events(ADSB_TOPIC, batch.events)
            print(
                f"Published {count} ADS-B state vectors to {ADSB_TOPIC}; "
                f"skipped {batch.skipped_without_position} without positions."
            )
        else:
            with OpenMeteoClient() as client:
                events = client.fetch_hourly(
                    args.latitude,
                    args.longitude,
                    args.start_date,
                    args.end_date,
                )
            count = publish_events(WEATHER_TOPIC, events)
            print(f"Published {count} hourly weather records to {WEATHER_TOPIC}.")
    except (DataApiError, httpx.HTTPError, KafkaError, ValueError) as error:
        parser.exit(2, f"error: {error}\n")


if __name__ == "__main__":
    main()
