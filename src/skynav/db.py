import logging
import os
import time
from typing import Any

import psycopg


LOGGER = logging.getLogger("skynav.db")


def connect() -> psycopg.Connection[Any]:
    return psycopg.connect(
        host=os.environ.get("DB_HOST", "localhost"),
        port=int(os.environ.get("DB_PORT", "5432")),
        dbname=os.environ.get("POSTGRES_DB", "skynav"),
        user=os.environ.get("POSTGRES_USER", "skynav"),
        password=os.environ.get("POSTGRES_PASSWORD", ""),
        connect_timeout=5,
    )


def connect_with_retry(attempts: int = 6) -> psycopg.Connection[Any]:
    if attempts < 1:
        raise ValueError("attempts must be at least 1")
    for attempt in range(1, attempts + 1):
        try:
            return connect()
        except psycopg.OperationalError as error:
            if attempt == attempts:
                raise
            delay = min(2 ** (attempt - 1), 8)
            LOGGER.warning(
                "PostgreSQL connection attempt %s/%s failed; retrying in %s seconds: %s",
                attempt,
                attempts,
                delay,
                error,
            )
            time.sleep(delay)
    raise RuntimeError("PostgreSQL connection retry loop ended unexpectedly")
