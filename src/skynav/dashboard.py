from contextlib import closing
from datetime import datetime
from typing import Any

import psycopg
import pydeck as pdk
import streamlit as st

from skynav.db import connect


AREA_OPTIONS = {
    "Seluruh Indonesia": ((-11.0, 6.0, 95.0, 141.0), (-2.5, 118.0, 4)),
    "Sumatra": ((-6.0, 6.0, 95.0, 106.0), (-0.5, 100.5, 5)),
    "Jawa": ((-9.0, -5.0, 105.0, 115.0), (-7.0, 110.0, 6)),
    "Kalimantan": ((-4.0, 7.0, 108.0, 119.0), (1.0, 113.5, 5)),
    "Sulawesi": ((-6.0, 6.0, 118.0, 125.0), (0.0, 121.5, 5)),
    "Papua": ((-10.0, -1.0, 129.0, 141.0), (-5.5, 135.0, 5)),
    "Jakarta": ((-7.1, -5.3, 105.8, 107.8), (-6.2, 106.8, 7)),
    "Surabaya": ((-8.2, -6.2, 112.1, 113.7), (-7.2, 112.9, 8)),
    "Medan": ((2.8, 4.0, 98.2, 99.2), (3.4, 98.7, 9)),
    "Makassar": ((-6.0, -4.8, 119.0, 120.0), (-5.4, 119.5, 9)),
    "Denpasar": ((-8.9, -8.3, 114.9, 115.9), (-8.6, 115.4, 9)),
    "Jayapura": ((-3.1, -1.8, 139.8, 141.0), (-2.5, 140.4, 9)),
}
TRAIL_MINUTES = 15
WEATHER_MAX_DISTANCE_METERS = 70_000
MAP_POINT_LIMIT = 5000
CITY_MARKERS = [
    {"name": "Medan", "latitude": 3.595, "longitude": 98.672, "kind": "Kota", "detail": "Sumatra"},
    {"name": "Jakarta", "latitude": -6.175, "longitude": 106.827, "kind": "Kota", "detail": "Jawa"},
    {"name": "Surabaya", "latitude": -7.257, "longitude": 112.752, "kind": "Kota", "detail": "Jawa"},
    {"name": "Makassar", "latitude": -5.147, "longitude": 119.432, "kind": "Kota", "detail": "Sulawesi"},
    {"name": "Denpasar", "latitude": -8.650, "longitude": 115.216, "kind": "Kota", "detail": "Bali"},
    {"name": "Jayapura", "latitude": -2.533, "longitude": 140.718, "kind": "Kota", "detail": "Papua"},
]


def _load_radar_data(
    area_bounds: tuple[float, float, float, float],
) -> tuple[
    datetime,
    str,
    int,
    int,
    datetime | None,
    int,
    datetime | None,
    list[tuple[Any, ...]],
    list[tuple[Any, ...]],
]:
    min_latitude, max_latitude, min_longitude, max_longitude = area_bounds
    envelope = (
        min_longitude,
        min_latitude,
        max_longitude,
        max_latitude,
    )
    with closing(connect()) as connection:
        database_time, postgis_version = connection.execute(
            "SELECT CURRENT_TIMESTAMP, PostGIS_Full_Version()"
        ).fetchone()
        adsb_count, active_aircraft, latest_snapshot = connection.execute(
            """
            SELECT COUNT(*), COUNT(DISTINCT icao24), MAX(snapshot_at)
            FROM adsb_state
            WHERE observed_at >= CURRENT_TIMESTAMP - INTERVAL '15 minutes'
              AND geom && ST_MakeEnvelope(%s, %s, %s, %s, 4326)
            """,
            envelope,
        ).fetchone()
        weather_count, latest_weather = connection.execute(
            """
            SELECT COUNT(DISTINCT (requested_latitude, requested_longitude)),
                   MAX(observed_at)
            FROM weather_sample
            WHERE model = 'forecast'
              AND observed_at >= CURRENT_TIMESTAMP - INTERVAL '90 minutes'
              AND requested_latitude BETWEEN %s AND %s
              AND requested_longitude BETWEEN %s AND %s
            """,
            (
                min_latitude,
                max_latitude,
                min_longitude,
                max_longitude,
            ),
        ).fetchone()
        adsb_rows = connection.execute(
            """
            SELECT a.icao24, a.callsign, a.aircraft_type, a.source,
                   a.observed_at, a.latitude, a.longitude,
                   a.baro_altitude_m, a.velocity_mps, a.heading_deg,
                   w.observed_at, w.requested_latitude,
                   w.requested_longitude, w.temperature_2m_c,
                   w.wind_speed_100m_ms, w.distance_m
            FROM adsb_state AS a
            LEFT JOIN LATERAL (
                SELECT sample.observed_at, sample.requested_latitude,
                       sample.requested_longitude, sample.temperature_2m_c,
                       sample.wind_speed_100m_ms,
                       ST_Distance(
                           ST_SetSRID(
                               ST_MakePoint(
                                   a.longitude, a.latitude
                               ), 4326
                           )::geography,
                           ST_SetSRID(
                               ST_MakePoint(
                                   sample.requested_longitude,
                                   sample.requested_latitude
                               ), 4326
                           )::geography
                       ) AS distance_m
                FROM weather_sample AS sample
                WHERE sample.model = 'forecast'
                  AND sample.observed_at BETWEEN
                      a.observed_at - INTERVAL '1 hour'
                      AND a.observed_at + INTERVAL '1 hour'
                  AND ST_DWithin(
                      ST_SetSRID(
                          ST_MakePoint(a.longitude, a.latitude), 4326
                      )::geography,
                      ST_SetSRID(
                          ST_MakePoint(
                              sample.requested_longitude,
                              sample.requested_latitude
                          ), 4326
                      )::geography,
                      %s
                  )
                ORDER BY ABS(
                    EXTRACT(EPOCH FROM (sample.observed_at - a.observed_at))
                ), distance_m
                LIMIT 1
            ) AS w ON TRUE
            WHERE a.observed_at >= CURRENT_TIMESTAMP - (%s * INTERVAL '1 minute')
              AND a.geom && ST_MakeEnvelope(%s, %s, %s, %s, 4326)
            ORDER BY a.icao24, a.observed_at
            LIMIT %s
            """,
            (
                WEATHER_MAX_DISTANCE_METERS,
                TRAIL_MINUTES,
                *envelope,
                MAP_POINT_LIMIT,
            ),
        ).fetchall()
        weather_rows = connection.execute(
            """
            SELECT DISTINCT ON (requested_latitude, requested_longitude)
                   requested_latitude, requested_longitude, observed_at,
                   temperature_2m_c, wind_speed_100m_ms
            FROM weather_sample
            WHERE model = 'forecast'
              AND observed_at >= CURRENT_TIMESTAMP - INTERVAL '90 minutes'
              AND requested_latitude BETWEEN %s AND %s
              AND requested_longitude BETWEEN %s AND %s
            ORDER BY requested_latitude, requested_longitude, observed_at DESC
            LIMIT %s
            """,
            (
                min_latitude,
                max_latitude,
                min_longitude,
                max_longitude,
                MAP_POINT_LIMIT,
            ),
        ).fetchall()

    return (
        database_time,
        postgis_version,
        adsb_count,
        active_aircraft,
        latest_snapshot,
        weather_count,
        latest_weather,
        adsb_rows,
        weather_rows,
    )


st.set_page_config(page_title="SkyNav", page_icon="✈️", layout="wide")
st.title("SkyNav")
st.caption("Pemantauan lalu lintas udara dan cuaca di Indonesia")

with st.sidebar:
    st.markdown("**Wilayah pemantauan**")
    selected_area = st.selectbox(
        "Pilihan wilayah",
        options=list(AREA_OPTIONS),
        index=0,
        label_visibility="collapsed",
    )
    st.caption("Posisi diperbarui collector ADS-B dan cuaca tiap 4–30 menit.")
selected_bounds, (area_latitude, area_longitude, area_zoom) = AREA_OPTIONS[selected_area]


@st.fragment(run_every="60s")
def render_radar() -> None:
    try:
        (
            database_time,
            postgis_version,
            adsb_count,
            active_aircraft,
            latest_snapshot,
            weather_count,
            latest_weather,
            adsb_rows,
            weather_rows,
        ) =         _load_radar_data(selected_bounds)
    except psycopg.Error as error:
        st.error(f"Tidak dapat membaca data PostgreSQL/PostGIS: {error}")
        return

    status_col, time_col = st.columns([1, 3], vertical_alignment="center")
    with status_col:
        st.badge("Database aktif", icon=":material/check_circle:", color="green")
    with time_col:
        st.caption(
            f"Waktu database: {database_time} · {postgis_version.split()[0]}"
        )

    with st.container(horizontal=True):
        st.metric("Pesawat aktif", f"{active_aircraft:,}", border=True)
        st.metric("Posisi pada jejak", f"{adsb_count:,}", border=True)
        st.metric("Titik cuaca", f"{weather_count:,}", border=True)
    st.caption(
        f"Snapshot ADS-B: {latest_snapshot or 'belum tersedia'} · "
        f"Cuaca terbaru: {latest_weather or 'belum tersedia'}"
    )

    tracks: dict[str, list[tuple[Any, ...]]] = {}
    latest_by_aircraft: dict[str, tuple[Any, ...]] = {}
    for row in adsb_rows:
        icao24 = row[0].strip()
        tracks.setdefault(icao24, []).append(row)
        latest_by_aircraft[icao24] = row

    path_data = []
    flight_points = []
    summary_rows = []
    for icao24, rows in tracks.items():
        latest = rows[-1]
        path = [[row[6], row[5]] for row in rows]
        if len(path) > 1 and len(set(tuple(point) for point in path)) > 1:
            path_data.append(
                {
                    "path": path,
                    "kind": "Jejak ADS-B",
                    "label": latest[1].strip() if latest[1] else icao24,
                    "detail": f"{len(path)} posisi dalam {TRAIL_MINUTES} menit",
                }
            )

    for icao24, row in latest_by_aircraft.items():
        (
            _,
            callsign,
            aircraft_type,
            source,
            observed_at,
            latitude,
            longitude,
            altitude,
            velocity,
            heading,
            weather_at,
            weather_latitude,
            weather_longitude,
            temperature,
            wind_speed,
            weather_distance,
        ) = row
        label = callsign.strip() if callsign and callsign.strip() else icao24
        altitude_text = f"{altitude:.0f} m" if altitude is not None else "n/a"
        speed_text = f"{velocity:.1f} m/s" if velocity is not None else "n/a"
        flight_points.append(
            {
                "latitude": latitude,
                "longitude": longitude,
                "kind": "ADS-B",
                "label": label,
                "detail": (
                    f"{icao24} · {observed_at:%H:%M:%S UTC} · "
                    f"{altitude_text} · {speed_text}"
                ),
                "heading": heading or 0,
            }
        )
        weather_text = "tidak ada pasangan cuaca"
        if weather_at is not None:
            weather_text = (
                f"{temperature:.1f} °C, angin {wind_speed:.1f} m/s "
                f"di {weather_latitude:.2f}, {weather_longitude:.2f}; "
                f"({weather_distance / 1000:.0f} km; {weather_at:%H:%M UTC})"
                if temperature is not None and wind_speed is not None
                else f"data cocok pada {weather_at:%H:%M UTC}"
            )
        summary_rows.append(
            {
                "Penerbangan": label,
                "ICAO24": icao24,
                "Tipe pesawat": aircraft_type or "tidak diketahui",
                "Posisi terakhir (UTC)": observed_at.strftime("%H:%M:%S"),
                "Kecepatan (m/s)": round(velocity, 1) if velocity is not None else None,
                "Cuaca terdekat": weather_text,
                "Estimasi emisi CO₂e": "Belum dihitung — model/profil belum tersedia",
                "Sumber posisi": source,
            }
        )

    weather_points = []
    for latitude, longitude, observed_at, temperature, wind_speed in weather_rows:
        temperature_text = (
            f"{temperature:.1f} °C" if temperature is not None else "n/a"
        )
        wind_text = f"{wind_speed:.1f} m/s" if wind_speed is not None else "n/a"
        weather_points.append(
            {
                "latitude": latitude,
                "longitude": longitude,
                "kind": "Open-Meteo",
                "label": f"{latitude:.3f}, {longitude:.3f}",
                "detail": (
                    f"{observed_at:%Y-%m-%d %H:%M UTC} · "
                    f"suhu {temperature_text} · angin {wind_text}"
                ),
            }
        )

    st.subheader(f"Peta lalu lintas — {selected_area}")
    st.caption(
        "Posisi diperbarui collector tiap 4 menit; tampilan diperbarui dari database "
        "tiap 60 detik. "
        f"Garis menunjukkan jejak {TRAIL_MINUTES} menit terakhir."
    )
    layers = []
    city_rows = [
        {**city, "label": city["name"]}
        for city in CITY_MARKERS
        if selected_bounds[0] <= city["latitude"] <= selected_bounds[1]
        and selected_bounds[2] <= city["longitude"] <= selected_bounds[3]
    ]
    if city_rows:
        layers.append(
            pdk.Layer(
                "ScatterplotLayer",
                data=city_rows,
                get_position="[longitude, latitude]",
                get_fill_color=[255, 255, 255, 180],
                get_line_color=[38, 50, 56, 220],
                get_radius=2500,
                line_width_min_pixels=1,
                pickable=True,
            )
        )
    if path_data:
        layers.append(
            pdk.Layer(
                "PathLayer",
                data=path_data,
                get_path="path",
                get_color=[25, 118, 210, 170],
                get_width=250,
                width_min_pixels=2,
                pickable=True,
                auto_highlight=True,
            )
        )
    layers.append(
        pdk.Layer(
            "ScatterplotLayer",
            data=flight_points,
            get_position="[longitude, latitude]",
            get_fill_color=[25, 118, 210, 230],
            get_line_color=[255, 255, 255, 230],
            get_radius=1400,
            line_width_min_pixels=1,
            pickable=True,
            auto_highlight=True,
        )
    )
    if weather_points:
        layers.append(
            pdk.Layer(
                "ScatterplotLayer",
                data=weather_points,
                get_position="[longitude, latitude]",
                get_fill_color=[245, 166, 35, 210],
                get_line_color=[255, 255, 255, 220],
                get_radius=4000,
                line_width_min_pixels=1,
                pickable=True,
                auto_highlight=True,
            )
        )

    st.pydeck_chart(
        pdk.Deck(
            layers=layers,
            initial_view_state=pdk.ViewState(
                latitude=area_latitude,
                longitude=area_longitude,
                zoom=area_zoom,
            ),
            map_style=None,
            tooltip={"html": "<b>{kind}</b><br/>{label}<br/>{detail}"},
        ),
        height=600,
    )

    if summary_rows:
        st.subheader("Ringkasan per penerbangan")
        with st.container(border=True):
            st.dataframe(summary_rows, hide_index=True)
    if not flight_points:
        st.info(
            "Belum ada posisi terbaru di area ini. Collector ADS-B mengambil snapshot "
            "berkala; jejak muncul setelah pesawat memiliki beberapa posisi."
        )
    if not weather_points:
        st.info("Menunggu sampel cuaca terbaru dari collector Open-Meteo.")

    st.caption(
        "Posisi dari [adsb.lol](https://adsb.lol), berlisensi "
        "[ODbL 1.0](https://opendatacommons.org/licenses/odbl/1-0/); atribusi "
        "dan ketentuan share-alike berlaku untuk basis data turunan yang dipublikasikan. "
        "Cuaca dari [Open-Meteo](https://open-meteo.com/). "
        "Cuaca adalah data model prakiraan Open-Meteo, dicocokkan dalam ±1 jam "
        f"dan {WEATHER_MAX_DISTANCE_METERS // 1000} km. "
        "Emisi belum dihitung sampai model serta profil pesawat tersedia."
    )


render_radar()
