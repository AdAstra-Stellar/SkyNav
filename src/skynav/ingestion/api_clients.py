from dataclasses import dataclass
from datetime import datetime, timezone
import math
from typing import Any

import httpx


OPENSKY_TOKEN_URL = (
    "https://auth.opensky-network.org/auth/realms/opensky-network/"
    "protocol/openid-connect/token"
)
OPENSKY_STATES_URL = "https://opensky-network.org/api/states/all"
OPEN_METEO_ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
OPEN_METEO_FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
ADSB_LOL_POINT_URL = "https://api.adsb.lol/v2/point"


class DataApiError(RuntimeError):
    pass


class RateLimitError(DataApiError):
    def __init__(self, message: str, retry_after: float | None = None) -> None:
        super().__init__(message)
        self.retry_after = retry_after


@dataclass(frozen=True)
class PositionBatch:
    events: tuple[dict[str, Any], ...]
    skipped_without_position: int


class OpenSkyClient:
    def __init__(
        self,
        client_id: str | None,
        client_secret: str | None,
        http_client: httpx.Client | None = None,
    ) -> None:
        self._client_id = client_id
        self._client_secret = client_secret
        self._http = http_client or httpx.Client(timeout=20.0)
        self._owns_http_client = http_client is None

    def close(self) -> None:
        if self._owns_http_client:
            self._http.close()

    def __enter__(self) -> "OpenSkyClient":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def fetch_snapshot(
        self,
        as_of: datetime,
        bbox: tuple[float, float, float, float],
        icao24: tuple[str, ...] = (),
    ) -> PositionBatch:
        as_of = _validate_opensky_time(as_of)
        lamin, lomin, lamax, lomax = _validate_bbox(bbox)
        token = self._get_access_token()

        params: list[tuple[str, str]] = [
            ("time", str(int(as_of.timestamp()))),
            ("lamin", str(lamin)),
            ("lomin", str(lomin)),
            ("lamax", str(lamax)),
            ("lomax", str(lomax)),
        ]
        params.extend(("icao24", address) for address in icao24)
        response = self._http.get(
            OPENSKY_STATES_URL,
            params=params,
            headers={"Authorization": f"Bearer {token}"},
        )
        _raise_api_status(response, "OpenSky state-vector request")
        payload = _json_object(response, "OpenSky state-vector response")
        snapshot_time = payload.get("time")
        states = payload.get("states") or []
        if not isinstance(snapshot_time, int) or not isinstance(states, list):
            raise DataApiError("OpenSky returned an unexpected state-vector shape")

        events: list[dict[str, Any]] = []
        skipped_without_position = 0
        for state in states:
            if not isinstance(state, list) or len(state) < 17:
                raise DataApiError("OpenSky returned a malformed state vector")
            longitude = _optional_float(state[5], "longitude")
            latitude = _optional_float(state[6], "latitude")
            if longitude is None or latitude is None:
                skipped_without_position += 1
                continue
            if not -180 <= longitude <= 180 or not -90 <= latitude <= 90:
                raise DataApiError("OpenSky returned coordinates outside WGS84 bounds")

            icao = state[0]
            if not isinstance(icao, str) or not icao:
                raise DataApiError("OpenSky returned a state without an ICAO24 address")
            position_time = state[3]
            observed_at = position_time if isinstance(position_time, int) else snapshot_time
            record = {
                "icao24": icao.lower(),
                "observed_at_unix": observed_at,
                "snapshot_at_unix": snapshot_time,
                "latitude": latitude,
                "longitude": longitude,
                "baro_altitude_m": _optional_float(state[7], "barometric altitude"),
                "on_ground": state[8] if isinstance(state[8], bool) else None,
                "velocity_mps": _optional_float(state[9], "velocity"),
                "heading_deg": _optional_float(state[10], "true track"),
                "vertical_rate_mps": _optional_float(state[11], "vertical rate"),
                "geo_altitude_m": _optional_float(state[13], "geometric altitude"),
                "position_source": state[16]
                if isinstance(state[16], int)
                else None,
            }
            events.append(
                {
                    "schema_version": 1,
                    "event_type": "adsb.state.v1",
                    "source": "opensky",
                    "state": record,
                }
            )
        return PositionBatch(tuple(events), skipped_without_position)

    def _get_access_token(self) -> str:
        if not self._client_id or not self._client_secret:
            raise DataApiError(
                "Set OPEN_SKY_CLIENT_ID and OPEN_SKY_CLIENT_SECRET to use OpenSky"
            )
        response = self._http.post(
            OPENSKY_TOKEN_URL,
            data={
                "grant_type": "client_credentials",
                "client_id": self._client_id,
                "client_secret": self._client_secret,
            },
        )
        _raise_api_status(response, "OpenSky OAuth token request")
        payload = _json_object(response, "OpenSky OAuth response")
        token = payload.get("access_token")
        if not isinstance(token, str) or not token:
            raise DataApiError("OpenSky OAuth response did not contain an access token")
        return token


class AdsbLolClient:
    def __init__(
        self,
        api_key: str | None = None,
        http_client: httpx.Client | None = None,
    ) -> None:
        self._api_key = api_key
        self._http = http_client or httpx.Client(timeout=20.0)
        self._owns_http_client = http_client is None

    def close(self) -> None:
        if self._owns_http_client:
            self._http.close()

    def __enter__(self) -> "AdsbLolClient":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def fetch_snapshot(
        self,
        latitude: float,
        longitude: float,
        radius_nm: int,
    ) -> PositionBatch:
        _validate_coordinates(latitude, longitude)
        if not 0 <= radius_nm <= 250:
            raise ValueError("radius_nm must be between 0 and 250")
        headers = {"x-api-key": self._api_key} if self._api_key else {}
        response = self._http.get(
            f"{ADSB_LOL_POINT_URL}/{latitude}/{longitude}/{radius_nm}",
            headers=headers,
        )
        if response.status_code == 429:
            retry_after = response.headers.get("Retry-After")
            try:
                retry_seconds = float(retry_after) if retry_after else None
            except ValueError:
                retry_seconds = None
            raise RateLimitError(
                "adsb.lol quota exceeded",
                retry_seconds,
            )
        _raise_api_status(response, "adsb.lol position request")
        payload = _json_object(response, "adsb.lol position response")
        snapshot_at_ms = payload.get("now")
        aircraft = payload.get("ac") or []
        if (
            isinstance(snapshot_at_ms, bool)
            or not isinstance(snapshot_at_ms, (int, float))
            or not math.isfinite(snapshot_at_ms)
            or not isinstance(aircraft, list)
        ):
            raise DataApiError("adsb.lol returned an unexpected position response")
        snapshot_at = snapshot_at_ms / 1000

        events: list[dict[str, Any]] = []
        skipped_without_position = 0
        for item in aircraft:
            if not isinstance(item, dict):
                raise DataApiError("adsb.lol returned a malformed aircraft record")
            icao24 = item.get("hex")
            latitude_value = _optional_float(item.get("lat"), "latitude")
            longitude_value = _optional_float(item.get("lon"), "longitude")
            if latitude_value is None or longitude_value is None:
                skipped_without_position += 1
                continue
            _validate_coordinates(latitude_value, longitude_value)
            if not isinstance(icao24, str) or len(icao24.strip()) != 6:
                raise DataApiError("adsb.lol returned an invalid ICAO24 address")

            seen_position = _optional_float(item.get("seen_pos"), "position age")
            if seen_position is not None and seen_position < 0:
                raise DataApiError("adsb.lol returned a negative position age")
            observed_at = snapshot_at - (seen_position or 0)
            raw_baro_altitude = item.get("alt_baro")
            on_ground = (
                True
                if raw_baro_altitude == "ground"
                else False
                if isinstance(raw_baro_altitude, (int, float))
                and not isinstance(raw_baro_altitude, bool)
                else None
            )
            baro_altitude = (
                _optional_float(raw_baro_altitude, "barometric altitude")
                if on_ground is not True
                else None
            )
            geo_altitude = _optional_float(item.get("alt_geom"), "geometric altitude")
            ground_speed = _optional_float(item.get("gs"), "ground speed")
            vertical_rate = _optional_float(item.get("baro_rate"), "vertical rate")
            callsign = item.get("flight")
            aircraft_type = item.get("t")
            state = {
                "icao24": icao24.strip().lower(),
                "callsign": callsign.strip() if isinstance(callsign, str) else None,
                "aircraft_type": (
                    aircraft_type.strip().upper()
                    if isinstance(aircraft_type, str)
                    else None
                ),
                "observed_at_unix": observed_at,
                "snapshot_at_unix": snapshot_at,
                "latitude": latitude_value,
                "longitude": longitude_value,
                "baro_altitude_m": (
                    baro_altitude * 0.3048 if baro_altitude is not None else None
                ),
                "geo_altitude_m": (
                    geo_altitude * 0.3048 if geo_altitude is not None else None
                ),
                "on_ground": on_ground,
                "velocity_mps": (
                    ground_speed * 0.514444 if ground_speed is not None else None
                ),
                "heading_deg": _optional_float(item.get("track"), "track"),
                "vertical_rate_mps": (
                    vertical_rate * 0.00508 if vertical_rate is not None else None
                ),
                "position_source": None,
            }
            events.append(
                {
                    "schema_version": 1,
                    "event_type": "adsb.state.v1",
                    "source": "adsb_lol",
                    "state": state,
                }
            )
        return PositionBatch(tuple(events), skipped_without_position)


class OpenMeteoClient:
    def __init__(self, http_client: httpx.Client | None = None) -> None:
        self._http = http_client or httpx.Client(timeout=30.0)
        self._owns_http_client = http_client is None

    def close(self) -> None:
        if self._owns_http_client:
            self._http.close()

    def __enter__(self) -> "OpenMeteoClient":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def fetch_hourly(
        self,
        latitude: float,
        longitude: float,
        start_date: str,
        end_date: str,
    ) -> tuple[dict[str, Any], ...]:
        _validate_coordinates(latitude, longitude)
        if end_date < start_date:
            raise ValueError("end_date must be on or after start_date")

        response = self._http.get(
            OPEN_METEO_ARCHIVE_URL,
            params={
                "latitude": latitude,
                "longitude": longitude,
                "start_date": start_date,
                "end_date": end_date,
                "hourly": (
                    "temperature_2m,wind_speed_100m,wind_direction_100m"
                ),
                "temperature_unit": "celsius",
                "wind_speed_unit": "ms",
                "timeformat": "unixtime",
                "timezone": "GMT",
                "models": "era5",
            },
        )
        _raise_api_status(response, "Open-Meteo archive request")
        payload = _json_object(response, "Open-Meteo archive response")
        hourly = payload.get("hourly")
        if not isinstance(hourly, dict):
            raise DataApiError("Open-Meteo response did not contain hourly data")
        times = hourly.get("time")
        if not isinstance(times, list):
            raise DataApiError("Open-Meteo response did not contain hourly timestamps")
        variables = (
            "temperature_2m",
            "wind_speed_100m",
            "wind_direction_100m",
        )
        values: dict[str, list[Any]] = {}
        for variable in variables:
            variable_values = hourly.get(variable)
            if not isinstance(variable_values, list) or len(variable_values) != len(
                times
            ):
                raise DataApiError(
                    f"Open-Meteo returned incomplete hourly data for {variable}"
                )
            values[variable] = variable_values

        grid_lat = _required_finite_float(payload.get("latitude"), "grid latitude")
        grid_lon = _required_finite_float(payload.get("longitude"), "grid longitude")
        events: list[dict[str, Any]] = []
        for index, timestamp in enumerate(times):
            if not isinstance(timestamp, (int, float)) or not math.isfinite(timestamp):
                raise DataApiError("Open-Meteo returned an invalid hourly timestamp")
            events.append(
                {
                    "schema_version": 1,
                    "event_type": "weather.hourly.v1",
                    "source": "open_meteo",
                    "model": "era5",
                    "requested_latitude": latitude,
                    "requested_longitude": longitude,
                    "grid_latitude": grid_lat,
                    "grid_longitude": grid_lon,
                    "observed_at_unix": int(timestamp),
                    "temperature_2m_c": _optional_float(
                        values["temperature_2m"][index], "temperature"
                    ),
                    "wind_speed_100m_ms": _optional_float(
                        values["wind_speed_100m"][index], "wind speed"
                    ),
                    "wind_direction_100m_deg": _optional_float(
                        values["wind_direction_100m"][index], "wind direction"
                    ),
                }
            )
        if not events:
            raise DataApiError("Open-Meteo returned no hourly weather records")
        return tuple(events)

    def fetch_latest_forecast_hourly(
        self,
        latitude: float,
        longitude: float,
        as_of: datetime,
    ) -> dict[str, Any]:
        _validate_coordinates(latitude, longitude)
        if as_of.tzinfo is None or as_of.utcoffset() is None:
            raise ValueError("weather query time must include a timezone")
        as_of = as_of.astimezone(timezone.utc)
        response = self._http.get(
            OPEN_METEO_FORECAST_URL,
            params={
                "latitude": latitude,
                "longitude": longitude,
                "hourly": "temperature_2m,wind_speed_100m,wind_direction_100m",
                "wind_speed_unit": "ms",
                "timeformat": "unixtime",
                "timezone": "GMT",
                "past_days": 1,
                "forecast_days": 1,
                "models": "best_match",
            },
        )
        _raise_api_status(response, "Open-Meteo forecast request")
        payload = _json_object(response, "Open-Meteo forecast response")
        hourly = payload.get("hourly")
        if not isinstance(hourly, dict):
            raise DataApiError("Open-Meteo forecast did not contain hourly data")
        times = hourly.get("time")
        if not isinstance(times, list):
            raise DataApiError("Open-Meteo forecast did not contain hourly timestamps")
        variables = (
            "temperature_2m",
            "wind_speed_100m",
            "wind_direction_100m",
        )
        values: dict[str, list[Any]] = {}
        for variable in variables:
            variable_values = hourly.get(variable)
            if not isinstance(variable_values, list) or len(variable_values) != len(
                times
            ):
                raise DataApiError(
                    f"Open-Meteo forecast returned incomplete hourly data for {variable}"
                )
            values[variable] = variable_values

        timestamps: list[float] = []
        for timestamp in times:
            if (
                isinstance(timestamp, bool)
                or not isinstance(timestamp, (int, float))
                or not math.isfinite(timestamp)
            ):
                raise DataApiError("Open-Meteo forecast returned an invalid timestamp")
            timestamps.append(float(timestamp))
        eligible = [
            index
            for index, timestamp in enumerate(timestamps)
            if timestamp <= as_of.timestamp()
        ]
        if not eligible:
            raise DataApiError("Open-Meteo forecast has no hourly sample before query time")
        index = max(eligible, key=timestamps.__getitem__)
        grid_latitude = _required_finite_float(payload.get("latitude"), "grid latitude")
        grid_longitude = _required_finite_float(
            payload.get("longitude"), "grid longitude"
        )
        return {
            "schema_version": 1,
            "event_type": "weather.hourly.v1",
            "source": "open_meteo",
            "model": "forecast",
            "requested_latitude": latitude,
            "requested_longitude": longitude,
            "grid_latitude": grid_latitude,
            "grid_longitude": grid_longitude,
            "observed_at_unix": timestamps[index],
            "temperature_2m_c": _optional_float(
                values["temperature_2m"][index], "temperature"
            ),
            "wind_speed_100m_ms": _optional_float(
                values["wind_speed_100m"][index], "wind speed"
            ),
            "wind_direction_100m_deg": _optional_float(
                values["wind_direction_100m"][index], "wind direction"
            ),
        }


def _validate_opensky_time(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("OpenSky query time must include a timezone")
    as_of = value.astimezone(timezone.utc)
    age = (datetime.now(timezone.utc) - as_of).total_seconds()
    if age < 60:
        raise ValueError("OpenSky query time must be at least 60 seconds in the past")
    if age > 3600:
        raise ValueError(
            "OpenSky API only supports authenticated state vectors up to one hour old"
        )
    return as_of


def _validate_bbox(
    bbox: tuple[float, float, float, float],
) -> tuple[float, float, float, float]:
    if len(bbox) != 4:
        raise ValueError("bbox must contain lamin, lomin, lamax, and lomax")
    lamin, lomin, lamax, lomax = bbox
    for coordinate, label in (
        (lamin, "lamin"),
        (lomin, "lomin"),
        (lamax, "lamax"),
        (lomax, "lomax"),
    ):
        if not math.isfinite(coordinate):
            raise ValueError(f"{label} must be finite")
    if not (-90 <= lamin < lamax <= 90):
        raise ValueError("bbox latitude bounds must satisfy -90 <= lamin < lamax <= 90")
    if not (-180 <= lomin < lomax <= 180):
        raise ValueError(
            "bbox longitude bounds must satisfy -180 <= lomin < lomax <= 180"
        )
    return bbox


def _validate_coordinates(latitude: float, longitude: float) -> None:
    if not math.isfinite(latitude) or not -90 <= latitude <= 90:
        raise ValueError("latitude must be finite and between -90 and 90")
    if not math.isfinite(longitude) or not -180 <= longitude <= 180:
        raise ValueError("longitude must be finite and between -180 and 180")


def _optional_float(value: Any, label: str) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise DataApiError(f"API returned a non-numeric {label}")
    result = float(value)
    if not math.isfinite(result):
        raise DataApiError(f"API returned a non-finite {label}")
    return result


def _required_finite_float(value: Any, label: str) -> float:
    result = _optional_float(value, label)
    if result is None:
        raise DataApiError(f"API response is missing {label}")
    return result


def _json_object(response: httpx.Response, label: str) -> dict[str, Any]:
    try:
        payload = response.json()
    except ValueError as error:
        raise DataApiError(f"{label} was not valid JSON") from error
    if not isinstance(payload, dict):
        raise DataApiError(f"{label} was not a JSON object")
    return payload


def _raise_api_status(response: httpx.Response, operation: str) -> None:
    if response.is_error:
        raise DataApiError(f"{operation} failed with HTTP {response.status_code}")
