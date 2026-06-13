"""Incrementally build a full launch history from the Launch Library 2 API.

The public API is rate-limited to ~15 requests/hour, so each run refreshes
the latest page and spends the rest of its budget backfilling older history.
Backfill progress is derived from the ``launches`` table itself: the oldest
stored ``net`` is used as a cursor for the next page, and the stored row
count vs. the API's reported total tells us when the backfill is complete.
Runs hourly until the backfill completes, then keeps the dataset current
with new launches and status updates.

Raw API records are written as-is to ``launches_staging`` and unfolded into
``launches`` by the ``unfold_launches()`` Postgres function — Airflow only
orchestrates the API calls and tells Postgres when to unfold.
"""

import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

DATABASE_URL = os.environ.get(
    "SPACE_DATABASE_URL",
    "postgresql+psycopg2://spacedata:spacedata@space-db:5432/spacedata",
)

BASE_URL = "https://ll.thespacedevs.com/2.2.0/launch/"
PAGE_SIZE = 100
MAX_REQUESTS_PER_RUN = 12  # stay under the ~15/hour limit


@dag(
    dag_id="space_launches",
    description="Fetch and incrementally backfill launch history from Launch Library 2",
    schedule="0 * * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=10)},
    tags=["space-data"],
)
def space_launches():
    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id="space_db",
        sql="""
            CREATE TABLE IF NOT EXISTS launches (
                id TEXT PRIMARY KEY,
                name TEXT,
                net TIMESTAMPTZ,
                status_name TEXT,
                status_abbrev TEXT,
                provider_name TEXT,
                provider_type TEXT,
                rocket_name TEXT,
                rocket_family TEXT,
                pad_name TEXT,
                pad_latitude DOUBLE PRECISION,
                pad_longitude DOUBLE PRECISION,
                location_name TEXT,
                country_code TEXT,
                orbit_name TEXT,
                orbit_abbrev TEXT
            );

            CREATE TABLE IF NOT EXISTS launches_staging (
                json_data JSONB NOT NULL
            );

            CREATE OR REPLACE FUNCTION unfold_launches() RETURNS void AS $$
            BEGIN
                INSERT INTO launches (
                    id, name, net, status_name, status_abbrev, provider_name, provider_type,
                    rocket_name, rocket_family, pad_name, pad_latitude, pad_longitude,
                    location_name, country_code, orbit_name, orbit_abbrev
                )
                SELECT
                    json_data->>'id',
                    json_data->>'name',
                    (json_data->>'net')::timestamptz,
                    json_data->'status'->>'name',
                    json_data->'status'->>'abbrev',
                    json_data->'launch_service_provider'->>'name',
                    json_data->'launch_service_provider'->>'type',
                    json_data->'rocket'->'configuration'->>'name',
                    json_data->'rocket'->'configuration'->>'family',
                    json_data->'pad'->>'name',
                    (json_data->'pad'->>'latitude')::double precision,
                    (json_data->'pad'->>'longitude')::double precision,
                    json_data->'pad'->'location'->>'name',
                    COALESCE(json_data->'pad'->'location'->>'country_code', json_data->'pad'->>'country_code'),
                    json_data->'mission'->'orbit'->>'name',
                    json_data->'mission'->'orbit'->>'abbrev'
                FROM launches_staging
                ON CONFLICT (id) DO UPDATE SET
                    name = EXCLUDED.name,
                    net = EXCLUDED.net,
                    status_name = EXCLUDED.status_name,
                    status_abbrev = EXCLUDED.status_abbrev,
                    provider_name = EXCLUDED.provider_name,
                    provider_type = EXCLUDED.provider_type,
                    rocket_name = EXCLUDED.rocket_name,
                    rocket_family = EXCLUDED.rocket_family,
                    pad_name = EXCLUDED.pad_name,
                    pad_latitude = EXCLUDED.pad_latitude,
                    pad_longitude = EXCLUDED.pad_longitude,
                    location_name = EXCLUDED.location_name,
                    country_code = EXCLUDED.country_code,
                    orbit_name = EXCLUDED.orbit_name,
                    orbit_abbrev = EXCLUDED.orbit_abbrev;

                TRUNCATE launches_staging;
            END;
            $$ LANGUAGE plpgsql;
            """,
    )

    @task
    def fetch_launches():
        import json

        import requests
        import sqlalchemy as sa

        engine = sa.create_engine(DATABASE_URL)

        def fetch_page(params: dict) -> dict | None:
            resp = requests.get(BASE_URL, params=params, timeout=30)
            if resp.status_code == 429:
                return None
            resp.raise_for_status()
            return resp.json()

        def unfold(records: list[dict]) -> tuple[int, datetime | None]:
            """Load raw records into staging, unfold into ``launches``, and return (row count, oldest net)."""
            with engine.begin() as conn:
                if records:
                    conn.execute(
                        sa.text("INSERT INTO launches_staging (json_data) VALUES (:json_data::jsonb)"),
                        [{"json_data": json.dumps(r)} for r in records],
                    )
                conn.execute(sa.text("SELECT unfold_launches()"))
                return conn.execute(sa.text("SELECT count(*), min(net) FROM launches")).one()

        requests_used = 0
        throttled = False
        total_count = None

        # 1. Refresh the most recent page (new launches + status updates).
        data = fetch_page({"limit": PAGE_SIZE, "offset": 0, "ordering": "-net"})
        requests_used += 1
        records = []
        if data is None:
            throttled = True
        else:
            total_count = data["count"]
            records = data["results"]

        stored_count, oldest_net = unfold(records)

        # 2. Walk backwards through history while requests remain and the API
        # still has launches older than what we've stored.
        while not throttled and requests_used < MAX_REQUESTS_PER_RUN and stored_count < total_count:
            data = fetch_page({"limit": PAGE_SIZE, "ordering": "-net", "net__lt": oldest_net.isoformat()})
            requests_used += 1
            if data is None:
                throttled = True
                break

            results = data["results"]
            if not results:
                break

            total_count = data["count"]
            stored_count, oldest_net = unfold(results)

        return {
            "rows": stored_count,
            "requests_used": requests_used,
            "throttled": throttled,
            "backfill_complete": total_count is not None and stored_count >= total_count,
            "total_count": total_count,
        }

    create_table >> fetch_launches()


space_launches()
