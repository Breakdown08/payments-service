"""initial schema: payments and outbox

Revision ID: 0001
Revises:
"""

from alembic import op

revision: str = "0001"
down_revision: str | None = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE payments (
            id uuid PRIMARY KEY,
            amount numeric(15,2) NOT NULL CHECK (amount > 0),
            currency varchar(3) NOT NULL CHECK (currency IN ('RUB','USD','EUR')),
            description text NOT NULL,
            metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
            status varchar(16) NOT NULL DEFAULT 'pending'
                CHECK (status IN ('pending','succeeded','failed')),
            idempotency_key varchar(255) NOT NULL UNIQUE,
            request_hash char(64) NOT NULL,
            webhook_url text NOT NULL,
            created_at timestamptz NOT NULL DEFAULT now(),
            processed_at timestamptz,
            webhook_delivered_at timestamptz,
            CHECK ((status = 'pending') = (processed_at IS NULL))
        )
        """
    )
    op.execute(
        """
        CREATE TABLE outbox (
            id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            event_id uuid NOT NULL UNIQUE,
            event_type varchar(64) NOT NULL,
            aggregate_id uuid NOT NULL REFERENCES payments (id),
            payload jsonb NOT NULL,
            created_at timestamptz NOT NULL DEFAULT now(),
            published_at timestamptz
        )
        """
    )
    op.execute("CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL")


def downgrade() -> None:
    op.execute("DROP TABLE outbox")
    op.execute("DROP TABLE payments")
