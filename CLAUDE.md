# CLAUDE.md

Airflow project running space-data pipelines (CelesTrak satellites, Launch
Library 2 launches) that write into the `spacedata` Postgres database (schema
lives alongside the `space-data` repo).

## DAG conventions

Each DAG is a single self-contained file in `dags/`, named `<dag_id>_dag.py`.
There is no shared pipeline package — helper functions, table definitions, and
the `@task` body all live in the same file. Keep it that way unless a DAG
genuinely needs to share logic with another.

### Avoid top-level code

Per the [Airflow best practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html),
module-level code runs on every DAG-file parse (every `min_file_process_interval`),
not just when a task executes. Keep top level to:

- The module docstring
- `os` / `datetime` / `timedelta` and `airflow.*` imports
- `DATABASE_URL = os.environ.get("SPACE_DATABASE_URL", "postgresql+psycopg2://spacedata:spacedata@space-db:5432/spacedata")`
- Plain Python constants (URLs, dicts, numeric constants)
- The `@dag` function definition itself and its `space_x()` call

Heavy imports (`pandas`, `requests`, `sqlalchemy`, provider-specific libs) and
any helper functions (fetch/dedupe, descriptive verb names, no underscore
prefix) belong **inside the `@task` callable** — imported and defined at the
top of that function so they're only loaded/built when the task actually runs.

### File structure

1. Module docstring describing what the pipeline does and any non-obvious
   external-API constraints (rate limits, caching windows, etc.) that shape
   the implementation.
2. Top-level constants as described above.
3. `@dag(...)` definition:
   - `dag_id` matches the file name minus `_dag.py`
   - `catchup=False`, `start_date=datetime(2024, 1, 1)`
   - `default_args={"retries": 1, "retry_delay": timedelta(minutes=10)}`
   - `tags=["space-data"]`
4. `create_table` task: a single `SQLExecuteQueryOperator(conn_id="space_db", ...)`
   that creates the target table, its `<table>_staging` table, and
   `CREATE OR REPLACE FUNCTION unfold_<table>()` (see below).
5. One `@task` that, inside its own body: imports heavy libs, fetches from the
   API, does any orchestration-only logic (e.g. cross-page/cross-group dedup,
   tagging records with metadata not present in the API response), bulk-inserts
   the raw JSON records into `<table>_staging`, and calls `SELECT unfold_<table>()`.
6. Wire with `create_table >> fetch_x()`.

### Data loading: staging table + unfold function

JSON is **not** flattened in Python. Each DAG's `@task` writes raw API records
as-is into a staging table and lets Postgres do the unfolding:

- `<table>_staging` has a single column: `json_data JSONB NOT NULL`.
- `create_table` defines (via `CREATE OR REPLACE FUNCTION`, so it's recreated —
  and kept in sync with the DAG code — on every run) an `unfold_<table>()`
  function that:
  - Extracts/casts fields from `json_data` with `->`/`->>` and computes any
    derived columns (e.g. orbit geometry via vis-viva) in SQL.
  - `INSERT ... ON CONFLICT (<pk>) DO UPDATE` into the target table. If a run
    needs to replace a subset of rows (e.g. by category), `DELETE` them first
    based on values read from staging — don't pass extra params into the
    function if staging already has the info.
  - `TRUNCATE`s the staging table at the end, so it's always empty between
    `@task` runs.
- The `@task` inserts with `INSERT INTO <table>_staging (json_data) VALUES
  (:json_data::jsonb)` (one row per record, via SQLAlchemy executemany with
  `json.dumps(record)`), then `SELECT unfold_<table>()`. Both happen in the
  same `engine.begin()` block so a failure rolls back the staging insert too.
- The function must be a no-op on empty staging (no rows deleted/inserted),
  since some runs fetch nothing new.

### State

No separate state/progress tables. Derive any cursor or completion check by
querying the target table directly (e.g. `SELECT count(*), min(net) FROM launches`,
queried right after `unfold_launches()` runs).

### Rate-limited / quota-limited APIs

Treat a 403/429 (or equivalent "nothing new"/throttled response) as a normal,
non-fatal outcome — skip that unit of work for the run rather than raising.
Return a summary dict from the `@task` (rows written, skipped/throttled info)
so it shows up in task logs.

### Postgres connection

`conn_id="space_db"` is defined via `AIRFLOW_CONN_SPACE_DB` in
`docker-compose.yml`, pointing at the `space-db` service on the
`space-data-net` network. Reuse this conn_id for any new pipeline writing to
the same database.
