"""initial schema

Revision ID: 0001
Revises:
"""

from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

FIRST_YEAR = 2018
LAST_YEAR = 2027


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE stations (
            id bigint PRIMARY KEY,
            name text NOT NULL,
            provider text,
            owner text,
            lat double precision,
            lon double precision,
            timezone text NOT NULL DEFAULT 'Asia/Kolkata',
            is_active boolean NOT NULL DEFAULT true,
            licence_note text
        )
        """
    )
    op.execute(
        """
        CREATE TABLE station_parameters (
            id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            station_id bigint NOT NULL REFERENCES stations (id),
            parameter text NOT NULL,
            units text NOT NULL,
            CONSTRAINT uq_station_parameters_series UNIQUE (station_id, parameter, units)
        )
        """
    )
    op.execute(
        """
        CREATE TABLE sensor_aliases (
            openaq_sensor_id bigint PRIMARY KEY,
            station_parameter_id integer NOT NULL REFERENCES station_parameters (id)
        )
        """
    )
    op.execute(
        """
        CREATE INDEX ix_sensor_aliases_station_parameter_id
            ON sensor_aliases (station_parameter_id)
        """
    )
    op.execute(
        """
        CREATE TABLE readings (
            station_parameter_id integer NOT NULL REFERENCES station_parameters (id),
            ts timestamptz NOT NULL,
            value numeric NOT NULL,
            source text NOT NULL,
            ingested_at timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT pk_readings PRIMARY KEY (station_parameter_id, ts),
            CONSTRAINT ck_readings_source CHECK (source IN ('api', 'archive'))
        ) PARTITION BY RANGE (ts)
        """
    )
    op.execute("CREATE INDEX ix_readings_ts_brin ON readings USING brin (ts)")
    op.execute(
        """
        CREATE FUNCTION create_readings_partition(month_start date) RETURNS text
        LANGUAGE plpgsql AS $fn$
        DECLARE
            first_day date := date_trunc('month', month_start)::date;
            start_ts timestamptz := first_day::timestamp AT TIME ZONE 'UTC';
            end_ts timestamptz :=
                (first_day + interval '1 month')::timestamp AT TIME ZONE 'UTC';
            part_name text := format('readings_%s', to_char(first_day, 'YYYY_MM'));
        BEGIN
            EXECUTE format(
                'CREATE TABLE IF NOT EXISTS %I PARTITION OF readings '
                'FOR VALUES FROM (%L) TO (%L)',
                part_name, start_ts, end_ts
            );
            RETURN part_name;
        END
        $fn$
        """
    )
    for year in range(FIRST_YEAR, LAST_YEAR + 1):
        for month in range(1, 13):
            op.execute(f"SELECT create_readings_partition(DATE '{year}-{month:02d}-01')")
    op.execute(
        """
        CREATE TABLE ingestion_jobs (
            id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            kind text NOT NULL,
            station_id bigint NOT NULL REFERENCES stations (id),
            day date NOT NULL,
            status text NOT NULL DEFAULT 'pending',
            attempts integer NOT NULL DEFAULT 0,
            locked_by text,
            lease_until timestamptz,
            last_error text,
            created_at timestamptz NOT NULL DEFAULT now(),
            updated_at timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT uq_ingestion_jobs_kind_station_day UNIQUE (kind, station_id, day),
            CONSTRAINT ck_ingestion_jobs_status
                CHECK (status IN ('pending', 'running', 'done', 'failed'))
        )
        """
    )
    op.execute(
        """
        CREATE INDEX ix_ingestion_jobs_claimable
            ON ingestion_jobs (kind, day)
            WHERE status IN ('pending', 'failed')
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE ingestion_jobs")
    op.execute("DROP FUNCTION create_readings_partition(date)")
    op.execute("DROP TABLE readings")
    op.execute("DROP TABLE sensor_aliases")
    op.execute("DROP TABLE station_parameters")
    op.execute("DROP TABLE stations")
