from datetime import datetime, timedelta, timezone
import unittest

import httpx

from skynav.ingestion.api_clients import (
    AdsbLolClient,
    DataApiError,
    OpenMeteoClient,
    OpenSkyClient,
    RateLimitError,
)


class OpenSkyClientTests(unittest.TestCase):
    def test_fetch_snapshot_authenticates_and_skips_states_without_positions(self):
        as_of = datetime.now(timezone.utc) - timedelta(minutes=20)
        snapshot_time = int(as_of.timestamp())
        state = [
            "abc123",
            "TEST123 ",
            "Testland",
            snapshot_time - 4,
            snapshot_time,
            10.5,
            20.5,
            1000,
            False,
            180,
            90,
            0,
            None,
            1100,
            None,
            False,
            0,
        ]
        no_position = state.copy()
        no_position[0] = "def456"
        no_position[5] = None
        no_position[6] = None
        requests_seen = []

        def handler(request):
            requests_seen.append(request)
            if request.url == httpx.URL(
                "https://auth.opensky-network.org/auth/realms/opensky-network/"
                "protocol/openid-connect/token"
            ):
                return httpx.Response(200, json={"access_token": "test-token"})
            return httpx.Response(
                200,
                json={"time": snapshot_time, "states": [state, no_position]},
            )

        http_client = httpx.Client(transport=httpx.MockTransport(handler))
        with OpenSkyClient("client-id", "client-secret", http_client) as client:
            batch = client.fetch_snapshot(
                as_of, (10.0, 20.0, 11.0, 21.0), ("abc123",)
            )

        self.assertEqual(len(batch.events), 1)
        self.assertEqual(batch.skipped_without_position, 1)
        self.assertEqual(batch.events[0]["state"]["observed_at_unix"], snapshot_time - 4)
        self.assertEqual(
            requests_seen[1].headers["Authorization"], "Bearer test-token"
        )
        self.assertEqual(requests_seen[1].url.params.get("time"), str(snapshot_time))
        http_client.close()

    def test_rejects_snapshot_outside_documented_history_window(self):
        client = OpenSkyClient("client-id", "client-secret")
        try:
            with self.assertRaisesRegex(ValueError, "up to one hour"):
                client.fetch_snapshot(
                    datetime.now(timezone.utc) - timedelta(hours=2),
                    (10.0, 20.0, 11.0, 21.0),
                )
        finally:
            client.close()

    def test_requires_oauth_credentials(self):
        client = OpenSkyClient(None, None)
        try:
            with self.assertRaisesRegex(DataApiError, "OPEN_SKY_CLIENT_ID"):
                client.fetch_snapshot(
                    datetime.now(timezone.utc) - timedelta(minutes=20),
                    (10.0, 20.0, 11.0, 21.0),
                )
        finally:
            client.close()


class OpenMeteoClientTests(unittest.TestCase):
    def test_fetch_hourly_creates_unit_labeled_weather_events(self):
        def handler(request):
            self.assertEqual(request.url.params["models"], "era5")
            self.assertEqual(request.url.params["wind_speed_unit"], "ms")
            return httpx.Response(
                200,
                json={
                    "latitude": 20.5,
                    "longitude": 10.5,
                    "hourly": {
                        "time": [1_700_000_000],
                        "temperature_2m": [12.0],
                        "wind_speed_100m": [8.5],
                        "wind_direction_100m": [245],
                    },
                },
            )

        http_client = httpx.Client(transport=httpx.MockTransport(handler))
        with OpenMeteoClient(http_client) as client:
            events = client.fetch_hourly(20.0, 10.0, "2023-11-14", "2023-11-14")

        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["wind_speed_100m_ms"], 8.5)
        self.assertEqual(events[0]["model"], "era5")
        http_client.close()

    def test_fetch_latest_forecast_hourly_selects_last_completed_sample(self):
        as_of = datetime.fromtimestamp(1_700_000_000, timezone.utc)

        def handler(request):
            self.assertEqual(request.url.host, "api.open-meteo.com")
            self.assertEqual(request.url.params["models"], "best_match")
            self.assertEqual(request.url.params["wind_speed_unit"], "ms")
            return httpx.Response(
                200,
                json={
                    "latitude": -6.25,
                    "longitude": 106.75,
                    "hourly": {
                        "time": [1_699_996_400, 1_700_000_000, 1_700_003_600],
                        "temperature_2m": [28.0, 29.0, 30.0],
                        "wind_speed_100m": [5.0, 6.0, 7.0],
                        "wind_direction_100m": [90, 100, 110],
                    },
                },
            )

        http_client = httpx.Client(transport=httpx.MockTransport(handler))
        with OpenMeteoClient(http_client) as client:
            event = client.fetch_latest_forecast_hourly(-6.2, 106.8, as_of)

        self.assertEqual(event["observed_at_unix"], 1_700_000_000)
        self.assertEqual(event["temperature_2m_c"], 29.0)
        self.assertEqual(event["model"], "forecast")
        http_client.close()

    def test_rejects_incomplete_hourly_series(self):
        http_client = httpx.Client(
            transport=httpx.MockTransport(
                lambda request: (
                    httpx.Response(
                        200,
                        json={
                            "latitude": 20.5,
                            "longitude": 10.5,
                            "hourly": {
                                "time": [1_700_000_000],
                                "temperature_2m": [12.0],
                                "wind_speed_100m": [],
                                "wind_direction_100m": [245],
                            },
                        },
                    )
                    if request.method == "GET"
                    else httpx.Response(405)
                )
            )
        )
        with OpenMeteoClient(http_client) as client:
            with self.assertRaisesRegex(DataApiError, "wind_speed_100m"):
                client.fetch_hourly(20.0, 10.0, "2023-11-14", "2023-11-14")
        http_client.close()


class AdsbLolClientTests(unittest.TestCase):
    def test_fetch_snapshot_normalizes_units_and_skips_missing_positions(self):
        def handler(request):
            self.assertEqual(
                request.url.path,
                "/v2/point/-6.2/106.8/50",
            )
            self.assertEqual(request.headers["x-api-key"], "test-key")
            return httpx.Response(
                200,
                json={
                    "now": 1_700_000_000_000,
                    "ac": [
                        {
                            "hex": "abc123",
                            "flight": "TEST123 ",
                            "t": "A320",
                            "seen_pos": 3.5,
                            "lat": -6.2,
                            "lon": 106.8,
                            "alt_baro": 35_000,
                            "alt_geom": 35_100,
                            "gs": 180,
                            "track": 90,
                            "baro_rate": -600,
                        },
                        {"hex": "def456", "lat": None, "lon": None},
                    ],
                },
            )

        http_client = httpx.Client(transport=httpx.MockTransport(handler))
        with AdsbLolClient("test-key", http_client) as client:
            batch = client.fetch_snapshot(-6.2, 106.8, 50)

        self.assertEqual(len(batch.events), 1)
        self.assertEqual(batch.skipped_without_position, 1)
        event = batch.events[0]
        self.assertEqual(event["source"], "adsb_lol")
        self.assertEqual(event["state"]["callsign"], "TEST123")
        self.assertEqual(event["state"]["aircraft_type"], "A320")
        self.assertAlmostEqual(event["state"]["observed_at_unix"], 1_699_999_996.5)
        self.assertAlmostEqual(event["state"]["baro_altitude_m"], 10_668)
        self.assertAlmostEqual(event["state"]["velocity_mps"], 92.59992)
        self.assertAlmostEqual(event["state"]["vertical_rate_mps"], -3.048)
        http_client.close()

    def test_rate_limit_preserves_retry_after(self):
        http_client = httpx.Client(
            transport=httpx.MockTransport(
                lambda request: httpx.Response(
                    429,
                    headers={"Retry-After": "120"},
                )
            )
        )
        with AdsbLolClient(http_client=http_client) as client:
            with self.assertRaises(RateLimitError) as raised:
                client.fetch_snapshot(-6.2, 106.8, 50)

        self.assertEqual(raised.exception.retry_after, 120)
        http_client.close()


if __name__ == "__main__":
    unittest.main()
