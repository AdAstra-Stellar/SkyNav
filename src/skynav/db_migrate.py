from contextlib import closing

from skynav.db import connect_with_retry


MIGRATIONS = (
    (
        "001_ingestion_tables",
        (
            "CREATE EXTENSION IF NOT EXISTS postgis",
            """
            CREATE TABLE IF NOT EXISTS adsb_state (
                icao24 CHAR(6) NOT NULL,
                observed_at TIMESTAMPTZ NOT NULL,
                snapshot_at TIMESTAMPTZ NOT NULL,
                latitude DOUBLE PRECISION NOT NULL
                    CHECK (latitude BETWEEN -90 AND 90),
                longitude DOUBLE PRECISION NOT NULL
                    CHECK (longitude BETWEEN -180 AND 180),
                geom geometry(Point, 4326) NOT NULL,
                baro_altitude_m DOUBLE PRECISION,
                geo_altitude_m DOUBLE PRECISION,
                on_ground BOOLEAN,
                velocity_mps DOUBLE PRECISION,
                heading_deg DOUBLE PRECISION,
                vertical_rate_mps DOUBLE PRECISION,
                position_source SMALLINT,
                ingested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (icao24, observed_at)
            )
            """,
            "CREATE INDEX IF NOT EXISTS adsb_state_geom_idx "
            "ON adsb_state USING GIST (geom)",
            "CREATE INDEX IF NOT EXISTS adsb_state_snapshot_idx "
            "ON adsb_state (snapshot_at)",
            """
            CREATE TABLE IF NOT EXISTS weather_sample (
                source TEXT NOT NULL,
                model TEXT NOT NULL,
                observed_at TIMESTAMPTZ NOT NULL,
                requested_latitude DOUBLE PRECISION NOT NULL
                    CHECK (requested_latitude BETWEEN -90 AND 90),
                requested_longitude DOUBLE PRECISION NOT NULL
                    CHECK (requested_longitude BETWEEN -180 AND 180),
                grid_latitude DOUBLE PRECISION NOT NULL
                    CHECK (grid_latitude BETWEEN -90 AND 90),
                grid_longitude DOUBLE PRECISION NOT NULL
                    CHECK (grid_longitude BETWEEN -180 AND 180),
                temperature_2m_c DOUBLE PRECISION,
                wind_speed_100m_ms DOUBLE PRECISION,
                wind_direction_100m_deg DOUBLE PRECISION,
                ingested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (
                    source, model, requested_latitude, requested_longitude,
                    observed_at
                )
            )
            """,
            "CREATE INDEX IF NOT EXISTS weather_sample_requested_idx "
            "ON weather_sample (requested_latitude, requested_longitude, observed_at)",
        ),
    ),
    (
        "002_radar_track_metadata",
        (
            "ALTER TABLE adsb_state ADD COLUMN IF NOT EXISTS "
            "source TEXT NOT NULL DEFAULT 'opensky'",
            "ALTER TABLE adsb_state ADD COLUMN IF NOT EXISTS callsign TEXT",
            "ALTER TABLE adsb_state ADD COLUMN IF NOT EXISTS aircraft_type TEXT",
            "CREATE INDEX IF NOT EXISTS adsb_state_observed_idx "
            "ON adsb_state (observed_at)",
        ),
    ),
)


def main() -> None:
    with closing(connect_with_retry()) as connection:
        with connection.transaction():
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS schema_migrations (
                    version TEXT PRIMARY KEY,
                    applied_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
                """
            )

        for version, statements in MIGRATIONS:
            with connection.transaction():
                applied = connection.execute(
                    "SELECT 1 FROM schema_migrations WHERE version = %s",
                    (version,),
                ).fetchone()
                if applied:
                    continue
                for statement in statements:
                    connection.execute(statement)
                connection.execute(
                    "INSERT INTO schema_migrations (version) VALUES (%s)",
                    (version,),
                )


if __name__ == "__main__":
    main()
