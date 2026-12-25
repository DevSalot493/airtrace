"""alert rules and alert state

Revision ID: 0004
Revises: 0003
"""

from alembic import op

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE alert_rules (
            id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            station_id bigint REFERENCES stations (id),
            kind text NOT NULL,
            parameter text,
            threshold numeric,
            clear_below numeric,
            min_duration_hours integer NOT NULL DEFAULT 1,
            clear_hours integer NOT NULL DEFAULT 2,
            cooldown_hours integer NOT NULL DEFAULT 0,
            max_age_hours integer,
            enabled boolean NOT NULL DEFAULT true,
            CONSTRAINT ck_alert_rules_shape CHECK (
                (kind = 'threshold' AND parameter IS NOT NULL
                    AND parameter IN ('pm25', 'pm10')
                    AND threshold IS NOT NULL AND clear_below IS NOT NULL
                    AND clear_below <= threshold)
                OR (kind = 'stale' AND max_age_hours IS NOT NULL
                    AND max_age_hours BETWEEN 1 AND 720)
            ),
            CONSTRAINT ck_alert_rules_durations CHECK (
                min_duration_hours >= 1 AND clear_hours >= 1 AND cooldown_hours >= 0
            )
        )
        """
    )
    op.execute(
        """
        CREATE TABLE alert_state (
            rule_id bigint NOT NULL REFERENCES alert_rules (id) ON DELETE CASCADE,
            station_id bigint NOT NULL REFERENCES stations (id),
            status text NOT NULL DEFAULT 'ok',
            since timestamptz,
            streak integer NOT NULL DEFAULT 0,
            last_hour timestamptz,
            resolved_at timestamptz,
            last_value numeric,
            CONSTRAINT pk_alert_state PRIMARY KEY (rule_id, station_id),
            CONSTRAINT ck_alert_state_status
                CHECK (status IN ('ok', 'pending', 'firing', 'resolved'))
        )
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE alert_state")
    op.execute("DROP TABLE alert_rules")
