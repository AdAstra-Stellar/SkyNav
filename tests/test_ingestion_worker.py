import unittest
from unittest.mock import Mock

from skynav.ingestion.kafka_publish import ADSB_TOPIC, WEATHER_TOPIC
from skynav.ingestion.worker import persist_event


class IngestionWorkerTests(unittest.TestCase):
    def test_persists_adsblol_source_and_flight_metadata(self):
        connection = Mock()
        event = {
            "schema_version": 1,
            "event_type": "adsb.state.v1",
            "source": "adsb_lol",
            "state": {
                "icao24": "abc123",
                "callsign": "TEST123",
                "aircraft_type": "A320",
                "observed_at_unix": 1_700_000_000,
                "snapshot_at_unix": 1_700_000_003,
                "latitude": -6.2,
                "longitude": 106.8,
                "baro_altitude_m": 10_000,
                "geo_altitude_m": 10_100,
                "on_ground": False,
                "velocity_mps": 220,
                "heading_deg": 90,
                "vertical_rate_mps": 0,
                "position_source": None,
            },
        }

        persist_event(connection, ADSB_TOPIC, event)

        parameters = connection.execute.call_args.args[1]
        self.assertEqual(parameters[:4], ("abc123", "adsb_lol", "TEST123", "A320"))
        self.assertIn("ON CONFLICT (icao24, observed_at) DO NOTHING", connection.execute.call_args.args[0])

    def test_persists_open_meteo_forecast_model(self):
        connection = Mock()
        event = {
            "schema_version": 1,
            "event_type": "weather.hourly.v1",
            "source": "open_meteo",
            "model": "forecast",
            "observed_at_unix": 1_700_000_000,
            "requested_latitude": -6.2,
            "requested_longitude": 106.8,
            "grid_latitude": -6.25,
            "grid_longitude": 106.75,
            "temperature_2m_c": 29.0,
            "wind_speed_100m_ms": 6.0,
            "wind_direction_100m_deg": 100,
        }

        persist_event(connection, WEATHER_TOPIC, event)

        parameters = connection.execute.call_args.args[1]
        self.assertEqual(parameters[:2], ("open_meteo", "forecast"))

    def test_rejects_unknown_adsb_source(self):
        connection = Mock()
        event = {
            "schema_version": 1,
            "event_type": "adsb.state.v1",
            "source": "unknown",
            "state": {},
        }

        with self.assertRaisesRegex(ValueError, "Unsupported ADS-B source"):
            persist_event(connection, ADSB_TOPIC, event)

        connection.execute.assert_not_called()


if __name__ == "__main__":
    unittest.main()
