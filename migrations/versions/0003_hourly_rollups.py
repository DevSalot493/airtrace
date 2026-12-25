"""hourly rollups and the dirty-hour queue

Revision ID: 0003
Revises: 0002
"""

from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE hourly_rollups (
            station_parameter_id integer NOT NULL
                REFERENCES station_parameters (id) ON DELETE CASCADE,
            hour_ts timestamptz NOT NULL,
            avg numeric NOT NULL,
            min numeric NOT NULL,
            max numeric NOT NULL,
            n_samples integer NOT NULL,
            CONSTRAINT pk_hourly_rollups PRIMARY KEY (station_parameter_id, hour_ts)
        )
        """
    )
    op.execute(
        """
        CREATE TABLE dirty_hours (
            station_parameter_id integer NOT NULL
                REFERENCES station_parameters (id) ON DELETE CASCADE,
            hour_ts timestamptz NOT NULL,
            marked_at timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT pk_dirty_hours PRIMARY KEY (station_parameter_id, hour_ts)
        )
        """
    )
    # Queue every hour that already has readings, so the first rebuild covers old data.
    op.execute(
        """
        INSERT INTO dirty_hours (station_parameter_id, hour_ts)
        SELECT DISTINCT station_parameter_id,
            date_trunc('hour', ts - interval '1 microsecond', 'Asia/Kolkata')
        FROM readings
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE dirty_hours")
    op.execute("DROP TABLE hourly_rollups")
