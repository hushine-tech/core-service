CREATE TABLE IF NOT EXISTS strategy_launch_operations (
    operation_id text PRIMARY KEY,
    user_id bigint NOT NULL,
    portfolio_id bigint NOT NULL,
    strategy_id bigint,
    session_id text DEFAULT ''::text NOT NULL,
    environment smallint NOT NULL,
    runtime_id text DEFAULT ''::text NOT NULL,
    state text DEFAULT 'applying'::text NOT NULL,
    primary_error_code text DEFAULT ''::text NOT NULL,
    primary_error_message text DEFAULT ''::text NOT NULL,
    primary_error_detail_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    completed_at timestamp with time zone,
    CONSTRAINT strategy_launch_operations_user_id_fkey
        FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE RESTRICT,
    CONSTRAINT strategy_launch_operations_portfolio_id_fkey
        FOREIGN KEY (portfolio_id) REFERENCES portfolios(portfolio_id) ON DELETE RESTRICT,
    CONSTRAINT chk_strategy_launch_operations_identity
        CHECK (btrim(operation_id) <> ''),
    CONSTRAINT chk_strategy_launch_operations_environment
        CHECK (environment IN (0, 1, 2)),
    CONSTRAINT chk_strategy_launch_operations_state
        CHECK (state IN ('applying', 'committed', 'failed', 'recovery_required')),
    CONSTRAINT chk_strategy_launch_operations_error_detail
        CHECK (jsonb_typeof(primary_error_detail_json) = 'object')
);

CREATE TABLE IF NOT EXISTS strategy_leverage_apply_attempts (
    operation_id text NOT NULL,
    ordinal integer NOT NULL,
    venue_id bigint NOT NULL,
    exchange smallint NOT NULL,
    environment smallint NOT NULL,
    market smallint NOT NULL,
    symbol text NOT NULL,
    previous_leverage integer,
    target_leverage integer NOT NULL,
    confirmed_leverage integer,
    apply_status text DEFAULT 'pending'::text NOT NULL,
    apply_error_code text DEFAULT ''::text NOT NULL,
    apply_error_message text DEFAULT ''::text NOT NULL,
    apply_retryable boolean DEFAULT false NOT NULL,
    rollback_status text DEFAULT 'not_required'::text NOT NULL,
    rollback_error_code text DEFAULT ''::text NOT NULL,
    rollback_error_message text DEFAULT ''::text NOT NULL,
    rollback_retryable boolean DEFAULT false NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    PRIMARY KEY (operation_id, ordinal),
    CONSTRAINT strategy_leverage_apply_attempts_operation_id_fkey
        FOREIGN KEY (operation_id)
        REFERENCES strategy_launch_operations(operation_id)
        ON DELETE CASCADE,
    CONSTRAINT strategy_leverage_apply_attempts_venue_id_fkey
        FOREIGN KEY (venue_id) REFERENCES venues(venue_id) ON DELETE RESTRICT,
    CONSTRAINT uq_strategy_leverage_apply_attempts_target
        UNIQUE (operation_id, venue_id, market, symbol),
    CONSTRAINT chk_strategy_leverage_apply_attempts_ordinal
        CHECK (ordinal >= 0),
    CONSTRAINT chk_strategy_leverage_apply_attempts_route
        CHECK (
            exchange IN (1, 2)
            AND environment IN (0, 1, 2)
            AND market IN (2, 3)
            AND symbol = upper(btrim(symbol))
            AND symbol <> ''
        ),
    CONSTRAINT chk_strategy_leverage_apply_attempts_values
        CHECK (
            target_leverage > 0
            AND (previous_leverage IS NULL OR previous_leverage > 0)
            AND (confirmed_leverage IS NULL OR confirmed_leverage > 0)
        ),
    CONSTRAINT chk_strategy_leverage_apply_attempts_apply_status
        CHECK (apply_status IN (
            'pending', 'unchanged', 'confirmed', 'set_failed',
            'confirm_failed', 'unknown'
        )),
    CONSTRAINT chk_strategy_leverage_apply_attempts_rollback_status
        CHECK (rollback_status IN (
            'not_required', 'pending', 'rolled_back', 'rollback_failed', 'unknown'
        ))
);

CREATE TABLE IF NOT EXISTS strategy_target_admissions (
    operation_id text NOT NULL,
    exchange smallint NOT NULL,
    environment smallint NOT NULL,
    credential_fingerprint text NOT NULL,
    market smallint NOT NULL,
    symbol text NOT NULL,
    venue_id bigint NOT NULL,
    session_id text,
    state text DEFAULT 'active'::text NOT NULL,
    lease_expires_at timestamp with time zone,
    recovery_error_code text DEFAULT ''::text NOT NULL,
    recovery_error_message text DEFAULT ''::text NOT NULL,
    acquired_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    released_at timestamp with time zone,
    PRIMARY KEY (
        operation_id, exchange, environment, credential_fingerprint, market, symbol
    ),
    CONSTRAINT strategy_target_admissions_operation_id_fkey
        FOREIGN KEY (operation_id)
        REFERENCES strategy_launch_operations(operation_id)
        ON DELETE CASCADE,
    CONSTRAINT strategy_target_admissions_venue_id_fkey
        FOREIGN KEY (venue_id) REFERENCES venues(venue_id) ON DELETE RESTRICT,
    CONSTRAINT strategy_target_admissions_session_id_fkey
        FOREIGN KEY (session_id)
        REFERENCES strategy_sessions(session_id)
        ON DELETE SET NULL,
    CONSTRAINT chk_strategy_target_admissions_route
        CHECK (
            exchange IN (1, 2)
            AND environment IN (1, 2)
            AND market IN (2, 3)
            AND btrim(credential_fingerprint) <> ''
            AND symbol = upper(btrim(symbol))
            AND symbol <> ''
        ),
    CONSTRAINT chk_strategy_target_admissions_state
        CHECK (state IN ('active', 'recovery_required', 'released')),
    CONSTRAINT chk_strategy_target_admissions_release
        CHECK (
            (state = 'released' AND released_at IS NOT NULL)
            OR (state <> 'released' AND released_at IS NULL)
        )
);

ALTER TABLE strategy_target_admissions
    ADD COLUMN IF NOT EXISTS lease_expires_at timestamp with time zone;

DO $strategy_leverage_admission$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = to_regclass('strategy_target_admissions')
          AND conname = 'chk_strategy_target_admissions_lease'
    ) THEN
        ALTER TABLE strategy_target_admissions
            ADD CONSTRAINT chk_strategy_target_admissions_lease
            CHECK (
                (state = 'active' AND (
                    (session_id IS NULL AND lease_expires_at IS NOT NULL)
                    OR (session_id IS NOT NULL AND lease_expires_at IS NULL)
                ))
                OR (state <> 'active' AND lease_expires_at IS NULL)
            );
    END IF;
END
$strategy_leverage_admission$;

CREATE UNIQUE INDEX IF NOT EXISTS uidx_strategy_target_admissions_holder
    ON strategy_target_admissions
    (exchange, environment, credential_fingerprint, market, symbol)
    WHERE state IN ('active', 'recovery_required');

CREATE INDEX IF NOT EXISTS idx_strategy_target_admissions_session
    ON strategy_target_admissions (session_id, state)
    WHERE session_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS strategy_session_target_facts (
    session_id text NOT NULL,
    venue_id bigint NOT NULL,
    exchange smallint NOT NULL,
    environment smallint NOT NULL,
    market smallint NOT NULL,
    symbol text NOT NULL,
    effective_leverage integer NOT NULL,
    leverage_source text NOT NULL,
    previous_leverage integer,
    confirmed_leverage integer NOT NULL,
    confirmed_at timestamp with time zone NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    PRIMARY KEY (session_id, venue_id, market, symbol),
    CONSTRAINT strategy_session_target_facts_session_id_fkey
        FOREIGN KEY (session_id)
        REFERENCES strategy_sessions(session_id)
        ON DELETE CASCADE,
    CONSTRAINT strategy_session_target_facts_session_venue_fkey
        FOREIGN KEY (session_id, venue_id)
        REFERENCES session_venues(session_id, venue_id)
        ON DELETE CASCADE,
    CONSTRAINT chk_strategy_session_target_facts_route
        CHECK (
            exchange IN (1, 2)
            AND environment IN (0, 1, 2)
            AND market IN (2, 3)
            AND symbol = upper(btrim(symbol))
            AND symbol <> ''
        ),
    CONSTRAINT chk_strategy_session_target_facts_values
        CHECK (
            effective_leverage > 0
            AND confirmed_leverage > 0
            AND (previous_leverage IS NULL OR previous_leverage > 0)
        ),
    CONSTRAINT chk_strategy_session_target_facts_source
        CHECK (leverage_source IN (
            'order_target', 'strategy_default', 'platform_default'
        ))
);

CREATE INDEX IF NOT EXISTS idx_strategy_session_target_facts_session
    ON strategy_session_target_facts (session_id, venue_id, symbol);
