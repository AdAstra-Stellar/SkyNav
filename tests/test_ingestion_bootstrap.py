from datetime import datetime, timezone
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from skynav.ingestion import bootstrap
from skynav.ingestion import adsb_collector
from skynav.ingestion.kafka_publish import ADSB_TOPIC, WEATHER_TOPIC


class IngestionBootstrapTests(unittest.TestCase):
    def test_adsb_collector_rotates_across_indonesia_area_points(self):
        area_names = [
            adsb_collector.area_for_cycle(index)[0]
            for index in range(len(adsb_collector.ADSB_AREAS))
        ]

        self.assertEqual(
            area_names,
            ["Medan", "Jakarta", "Surabaya", "Pontianak", "Makassar", "Jayapura"],
        )
        self.assertEqual(
            adsb_collector.area_for_cycle(len(adsb_collector.ADSB_AREAS))[0],
            "Medan",
        )

    def test_weather_archive_window_uses_seven_days_with_five_day_delay(self):
        start_date, end_date = bootstrap._weather_date_range(
            datetime(2026, 12, 20, 12, tzinfo=timezone.utc)
        )

        self.assertEqual(start_date, "2026-12-09")
        self.assertEqual(end_date, "2026-12-15")

    @patch.dict(
        "os.environ",
        {"OPEN_SKY_CLIENT_ID": "", "OPEN_SKY_CLIENT_SECRET": ""},
        clear=False,
    )
    @patch("skynav.ingestion.bootstrap.publish_events", return_value=7)
    @patch("skynav.ingestion.bootstrap.OpenMeteoClient")
    def test_bootstrap_publishes_all_weather_regions_without_opensky_credentials(
        self, open_meteo_class, publish_events
    ):
        client = open_meteo_class.return_value.__enter__.return_value
        client.fetch_hourly.return_value = ({"event_type": "weather.hourly.v1"},)

        bootstrap.run(datetime(2026, 12, 20, 12, tzinfo=timezone.utc))

        self.assertEqual(client.fetch_hourly.call_count, 7)
        self.assertEqual(publish_events.call_count, 1)
        self.assertEqual(publish_events.call_args.args[0], WEATHER_TOPIC)
        self.assertEqual(len(publish_events.call_args.args[1]), 7)

    @patch.dict(
        "os.environ",
        {"OPEN_SKY_CLIENT_ID": "client-id", "OPEN_SKY_CLIENT_SECRET": "secret"},
        clear=False,
    )
    @patch("skynav.ingestion.bootstrap.publish_events")
    @patch("skynav.ingestion.bootstrap.OpenSkyClient")
    @patch("skynav.ingestion.bootstrap.OpenMeteoClient")
    def test_bootstrap_publishes_recent_indonesia_snapshot(
        self, open_meteo_class, open_sky_class, publish_events
    ):
        open_meteo_class.return_value.__enter__.return_value.fetch_hourly.return_value = ()
        batch = SimpleNamespace(
            events=({"event_type": "adsb.state.v1"},),
            skipped_without_position=0,
        )
        open_sky_class.return_value.__enter__.return_value.fetch_snapshot.return_value = (
            batch
        )
        now = datetime(2026, 12, 20, 12, tzinfo=timezone.utc)

        bootstrap.run(now)

        args, _ = open_sky_class.return_value.__enter__.return_value.fetch_snapshot.call_args
        self.assertEqual(args[0], datetime(2026, 12, 20, 11, 58, tzinfo=timezone.utc))
        self.assertEqual(args[1], bootstrap.INDONESIA_BBOX)
        self.assertEqual(publish_events.call_args.args[0], ADSB_TOPIC)


if __name__ == "__main__":
    unittest.main()
