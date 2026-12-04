package io.kotmod.postgres

/**
 * The Postgres tables the library's Postgres classes rely on: aggregate bookkeeping, the domain event
 * log, handled-command history and consumer offsets. Requires PostgreSQL 13 or later. Apps copy [ddl] into their own migrations; the
 * library's integration tests apply it directly.
 */
object DddSchema {
    /** The `CREATE TABLE` / `CREATE INDEX` statements, as one script. */
    val ddl: String =
        """
        CREATE TABLE ddd_aggregate_root (
            aggregate_type    VARCHAR(72)  NOT NULL,
            aggregate_id      VARCHAR(72)  NOT NULL,
            aggregate_version BIGINT       NOT NULL,
            last_sequence     BIGINT       NOT NULL,
            last_transaction_id XID8       NOT NULL DEFAULT pg_current_xact_id(),
            has_out_of_order_events BOOLEAN NOT NULL DEFAULT FALSE,
            created_at        TIMESTAMPTZ  NOT NULL,
            updated_at        TIMESTAMPTZ  NOT NULL,
            PRIMARY KEY (aggregate_type, aggregate_id)
        );

        CREATE TABLE ddd_domain_event (
            global_offset     BIGSERIAL    PRIMARY KEY,
            transaction_id    XID8         NOT NULL DEFAULT pg_current_xact_id(),
            aggregate_type    VARCHAR(72)  NOT NULL,
            aggregate_id      VARCHAR(72)  NOT NULL,
            aggregate_sequence BIGINT      NOT NULL,
            causation_id      VARCHAR(72)  NOT NULL,
            correlation_id    VARCHAR(72),
            event_id          VARCHAR(72)  NOT NULL UNIQUE,
            event_type        VARCHAR(255) NOT NULL,
            event_version     INTEGER      NOT NULL,
            event_payload     TEXT         NOT NULL,
            event_timestamp   TIMESTAMPTZ  NOT NULL,
            chain_link        BYTEA        CHECK (octet_length(chain_link) = 32),
            state_hash        BYTEA        CHECK (octet_length(state_hash) = 32)
        );
        CREATE INDEX idx_ddd_domain_event_aggregate
            ON ddd_domain_event (aggregate_type, aggregate_id, global_offset);
        CREATE INDEX idx_ddd_domain_event_position ON ddd_domain_event (transaction_id, global_offset);
        CREATE UNIQUE INDEX idx_ddd_domain_event_sequence
            ON ddd_domain_event (aggregate_type, aggregate_id, aggregate_sequence);

        CREATE TABLE ddd_command_history (
            aggregate_type    VARCHAR(72)  NOT NULL,
            aggregate_id      VARCHAR(72)  NOT NULL,
            command_id        VARCHAR(72)  NOT NULL,
            rejection_type    VARCHAR(255),
            rejection_payload TEXT,
            PRIMARY KEY (aggregate_type, aggregate_id, command_id)
        );

        CREATE TABLE ddd_consumer_offset (
            consumer_name       VARCHAR(255) PRIMARY KEY,
            last_transaction_id BIGINT       NOT NULL,
            last_offset         BIGINT       NOT NULL,
            updated_at          TIMESTAMPTZ  NOT NULL
        );

        CREATE TABLE ddd_reaction_row (
            queue_name    TEXT        NOT NULL,
            reaction_id   TEXT        NOT NULL,
            kind          TEXT        NOT NULL,
            line_key      TEXT,
            line_sequence BIGINT,
            line_ordinal  INT,
            item          TEXT        NOT NULL,
            attempts      INT         NOT NULL DEFAULT 0,
            blocked       BOOLEAN     NOT NULL DEFAULT FALSE,
            lease_until   TIMESTAMPTZ,
            updated_at    TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (queue_name, reaction_id)
        );
        CREATE UNIQUE INDEX ddd_reaction_row_line ON ddd_reaction_row (queue_name, line_key, line_sequence, line_ordinal);
        """.trimIndent()
}
