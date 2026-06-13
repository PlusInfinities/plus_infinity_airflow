"""Refresh the active-satellite orbital snapshot from CelesTrak.

CelesTrak refreshes its GP data every 2 hours and 403s repeat downloads of
the same group within that window, so this runs on a matching cadence.

Raw GP records (tagged with their source ``category``) are written as-is to
``satellites_staging`` and unfolded into ``satellites`` by the
``unfold_satellites()`` Postgres function, which also computes orbit geometry
via the vis-viva equation. Airflow only orchestrates the API calls, the
cross-group dedup, and tells Postgres when to unfold.
"""

import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

DATABASE_URL = os.environ.get(
    "SPACE_DATABASE_URL",
    "postgresql+psycopg2://spacedata:spacedata@space-db:5432/spacedata",
)

CELESTRAK_URL = "https://celestrak.org/NORAD/elements/gp.php"

# Ordered most-specific-first; "active" is the catch-all and goes last.
GROUPS = {
    "stations": "Space Stations",
    "starlink": "Starlink",
    "oneweb": "OneWeb",
    "iridium-NEXT": "Iridium NEXT",
    "gps-ops": "GPS",
    "glo-ops": "GLONASS",
    "galileo": "Galileo",
    "beidou": "BeiDou",
    "geo": "Geostationary",
    "active": "Other Active",
}


@dag(
    dag_id="space_satellites",
    description="Fetch active satellite orbital elements from CelesTrak",
    schedule="0 */3 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=10)},
    tags=["space-data"],
)
def space_satellites():
    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id="space_db",
        sql="""
            CREATE TABLE IF NOT EXISTS satellites (
                norad_id INTEGER PRIMARY KEY,
                name TEXT,
                intl_designator TEXT,
                category TEXT,
                inclination_deg DOUBLE PRECISION,
                eccentricity DOUBLE PRECISION,
                mean_motion_rev_day DOUBLE PRECISION,
                apogee_alt_km DOUBLE PRECISION,
                perigee_alt_km DOUBLE PRECISION,
                mean_alt_km DOUBLE PRECISION,
                period_min DOUBLE PRECISION,
                epoch TEXT
            );

            CREATE TABLE IF NOT EXISTS satellites_staging (
                json_data JSONB NOT NULL
            );

            CREATE OR REPLACE FUNCTION unfold_satellites() RETURNS void AS $$
            BEGIN
                -- Categories present in this run's staging rows replace any
                -- previously stored rows for those same categories.
                DELETE FROM satellites
                WHERE category IN (SELECT DISTINCT json_data->>'category' FROM satellites_staging);

                INSERT INTO satellites (
                    norad_id, name, intl_designator, category, inclination_deg, eccentricity,
                    mean_motion_rev_day, apogee_alt_km, perigee_alt_km, mean_alt_km, period_min, epoch
                )
                SELECT
                    norad_id, name, intl_designator, category, inclination_deg, eccentricity, mean_motion_rev_day,
                    -- vis-viva: semi-major axis from mean motion, then apogee/perigee/mean
                    -- altitude from eccentricity, minus Earth's radius.
                    semi_major_axis_km * (1 + eccentricity) - 6378.137,
                    semi_major_axis_km * (1 - eccentricity) - 6378.137,
                    semi_major_axis_km - 6378.137,
                    1440 / mean_motion_rev_day,
                    epoch
                FROM (
                    SELECT
                        (json_data->>'NORAD_CAT_ID')::integer AS norad_id,
                        json_data->>'OBJECT_NAME' AS name,
                        json_data->>'OBJECT_ID' AS intl_designator,
                        json_data->>'category' AS category,
                        (json_data->>'INCLINATION')::double precision AS inclination_deg,
                        (json_data->>'ECCENTRICITY')::double precision AS eccentricity,
                        (json_data->>'MEAN_MOTION')::double precision AS mean_motion_rev_day,
                        json_data->>'EPOCH' AS epoch,
                        cbrt(398600.4418 / ((json_data->>'MEAN_MOTION')::double precision * 2 * pi() / 86400) ^ 2) AS semi_major_axis_km
                    FROM satellites_staging
                ) parsed
                ON CONFLICT (norad_id) DO UPDATE SET
                    name = EXCLUDED.name,
                    intl_designator = EXCLUDED.intl_designator,
                    category = EXCLUDED.category,
                    inclination_deg = EXCLUDED.inclination_deg,
                    eccentricity = EXCLUDED.eccentricity,
                    mean_motion_rev_day = EXCLUDED.mean_motion_rev_day,
                    apogee_alt_km = EXCLUDED.apogee_alt_km,
                    perigee_alt_km = EXCLUDED.perigee_alt_km,
                    mean_alt_km = EXCLUDED.mean_alt_km,
                    period_min = EXCLUDED.period_min,
                    epoch = EXCLUDED.epoch;

                TRUNCATE satellites_staging;
            END;
            $$ LANGUAGE plpgsql;
            """,
    )

    @task
    def fetch_satellites():
        """Fetch all groups, dedupe, tag with category, and hand raw records to Postgres.

        Groups CelesTrak rejects (403, no update since last download) are skipped
        for this run; their previously-stored rows are left untouched.
        """
        import json

        import requests
        import sqlalchemy as sa

        engine = sa.create_engine(DATABASE_URL)

        def fetch_group(group: str) -> list[dict] | None:
            """Return the GP records for the group, or None if CelesTrak rejects the request.

            CelesTrak 403s repeat downloads of a group within its ~2 hour update window,
            so a 403 is treated as "nothing new" rather than a fatal error.
            """
            resp = requests.get(CELESTRAK_URL, params={"GROUP": group, "FORMAT": "json"}, timeout=60)
            if resp.status_code == 403:
                return None
            resp.raise_for_status()
            return resp.json()

        seen_ids: set[int] = set()
        records: list[dict] = []
        skipped_categories = []
        for group, category in GROUPS.items():
            items = fetch_group(group)
            if items is None:
                skipped_categories.append(category)
                continue
            for item in items:
                norad_id = item["NORAD_CAT_ID"]
                if norad_id in seen_ids:
                    continue
                seen_ids.add(norad_id)
                item["category"] = category
                records.append(item)

        with engine.begin() as conn:
            if records:
                conn.execute(
                    sa.text("INSERT INTO satellites_staging (json_data) VALUES (:json_data::jsonb)"),
                    [{"json_data": json.dumps(r)} for r in records],
                )
            conn.execute(sa.text("SELECT unfold_satellites()"))
            total_rows = conn.execute(sa.text("SELECT count(*) FROM satellites")).scalar_one()

        return {"rows": total_rows, "skipped_categories": skipped_categories}

    create_table >> fetch_satellites()


space_satellites()
