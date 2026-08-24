
--
-- Name: timescaledb; Type: EXTENSION; Schema: -; Owner: -
--

CREATE EXTENSION IF NOT EXISTS timescaledb WITH SCHEMA public;


--
-- Name: EXTENSION timescaledb; Type: COMMENT; Schema: -; Owner: -
--

COMMENT ON EXTENSION timescaledb IS 'Enables scalable inserts and complex queries for time-series data (Community Edition)';


SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: order_attempts; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS order_attempts (
    attempt_id text NOT NULL,
    intent_id text NOT NULL,
    "time" timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    mark_price numeric(38,18),
    client_order_id text,
    status smallint NOT NULL,
    error_code text DEFAULT ''::text NOT NULL,
    error_message text DEFAULT ''::text NOT NULL,
    exchange_order_id text,
    recovery_error text DEFAULT ''::text NOT NULL,
    post_only boolean DEFAULT false NOT NULL,
    good_till_date timestamp with time zone,
    reduce_only boolean DEFAULT false NOT NULL,
    risk_status text DEFAULT ''::text NOT NULL,
    risk_reasons_json jsonb DEFAULT '[]'::jsonb NOT NULL,
    recovery_started_at timestamp with time zone,
    next_recovery_at timestamp with time zone,
    recovery_deadline_at timestamp with time zone,
    recovery_attempts integer DEFAULT 0 NOT NULL,
    CONSTRAINT chk_order_attempts_status CHECK ((status = ANY (ARRAY[1, 2, 3, 4, 5, 6, 7, 8])))
);


--
-- Name: order_fills; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS order_fills (
    "time" timestamp with time zone NOT NULL,
    fill_id text NOT NULL,
    exchange_trade_id text,
    order_id text NOT NULL,
    exchange_order_id text,
    attempt_id text NOT NULL,
    intent_id text NOT NULL,
    qty numeric(38,18) NOT NULL,
    fill_price numeric(38,18) NOT NULL,
    fee numeric(38,18) DEFAULT 0 NOT NULL,
    fee_asset text DEFAULT ''::text NOT NULL,
    status smallint NOT NULL,
    quote_qty numeric(38,18),
    quote_qty_unresolved boolean DEFAULT false NOT NULL,
    CONSTRAINT chk_order_fills_status CHECK ((status = ANY (ARRAY[1, 2])))
);


--
-- Name: order_intents; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS order_intents (
    intent_id text NOT NULL,
    "time" timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    portfolio_id bigint NOT NULL,
    venue_id bigint NOT NULL,
    user_id bigint NOT NULL,
    strategy_id bigint,
    session_id text,
    environment smallint NOT NULL,
    exchange smallint NOT NULL,
    market smallint NOT NULL,
    symbol text NOT NULL,
    side smallint NOT NULL,
    position_side smallint DEFAULT 0 NOT NULL,
    order_type smallint NOT NULL,
    requested_qty numeric(38,18) NOT NULL,
    requested_price numeric(38,18),
    status smallint NOT NULL,
    reject_code text DEFAULT ''::text NOT NULL,
    reject_message text DEFAULT ''::text NOT NULL,
    post_only boolean DEFAULT false NOT NULL,
    good_till_date timestamp with time zone,
    reduce_only boolean DEFAULT false NOT NULL,
    CONSTRAINT chk_order_intents_environment CHECK ((environment = ANY (ARRAY[0, 1, 2]))),
    CONSTRAINT chk_order_intents_exchange CHECK ((exchange = ANY (ARRAY[1, 2]))),
    CONSTRAINT chk_order_intents_market CHECK ((market = ANY (ARRAY[1, 2, 3]))),
    CONSTRAINT chk_order_intents_order_type CHECK ((order_type = ANY (ARRAY[1, 2]))),
    CONSTRAINT chk_order_intents_side CHECK ((side = ANY (ARRAY[1, 2]))),
    CONSTRAINT chk_order_intents_status CHECK ((status = ANY (ARRAY[1, 2])))
);


--
-- Name: order_lifecycle_events; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS order_lifecycle_events (
    event_id bigint NOT NULL,
    session_id text,
    portfolio_id bigint NOT NULL,
    venue_id bigint NOT NULL,
    intent_id text,
    attempt_id text,
    order_id text,
    exchange_order_id text,
    exchange_trade_id text,
    event_type text NOT NULL,
    order_status text DEFAULT ''::text NOT NULL,
    fill_delta_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    order_state_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    occurred_at timestamp with time zone NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    environment smallint DEFAULT 0 NOT NULL,
    exchange smallint DEFAULT 0 NOT NULL,
    market smallint DEFAULT 0 NOT NULL,
    position_side smallint DEFAULT 0 NOT NULL,
    side text DEFAULT ''::text NOT NULL,
    event_source text DEFAULT ''::text NOT NULL,
    event_identity text,
    symbol text,
    CONSTRAINT chk_order_lifecycle_events_new_symbol CHECK (((symbol IS NOT NULL) AND (BTRIM(symbol) <> '')))
);


--
-- Name: order_lifecycle_events_event_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE IF NOT EXISTS order_lifecycle_events_event_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: order_lifecycle_events_event_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE order_lifecycle_events_event_id_seq OWNED BY order_lifecycle_events.event_id;


--
-- Name: orders; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS orders (
    order_id text NOT NULL,
    exchange_order_id text,
    client_order_id text,
    attempt_id text NOT NULL,
    intent_id text NOT NULL,
    orig_qty numeric(38,18) NOT NULL,
    executed_qty numeric(38,18) DEFAULT 0 NOT NULL,
    remaining_qty numeric(38,18) DEFAULT 0 NOT NULL,
    avg_price numeric(38,18) DEFAULT 0 NOT NULL,
    price numeric(38,18),
    status smallint NOT NULL,
    error_code text DEFAULT ''::text NOT NULL,
    error_message text DEFAULT ''::text NOT NULL,
    "time" timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    post_only boolean DEFAULT false NOT NULL,
    good_till_date timestamp with time zone,
    reduce_only boolean DEFAULT false NOT NULL,
    recovery_status text DEFAULT ''::text NOT NULL,
    recovery_started_at timestamp with time zone,
    next_check_at timestamp with time zone,
    recovery_deadline_at timestamp with time zone,
    last_recovery_error text DEFAULT ''::text NOT NULL,
    force_closed_at timestamp with time zone,
    cumulative_quote_qty numeric(38,18),
    CONSTRAINT chk_orders_status CHECK ((status = ANY (ARRAY[1, 2, 3, 4, 5, 6])))
);


--
-- Name: order_fill_identities; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS order_fill_identities (
    venue_id bigint NOT NULL,
    exchange smallint NOT NULL,
    market smallint NOT NULL,
    symbol text NOT NULL,
    exchange_order_id text NOT NULL,
    exchange_trade_id text NOT NULL,
    fill_id text NOT NULL,
    order_id text NOT NULL,
    first_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    last_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT order_fill_identities_pkey PRIMARY KEY (venue_id, exchange, market, symbol, exchange_order_id, exchange_trade_id),
    CONSTRAINT chk_order_fill_identities_symbol CHECK ((BTRIM(symbol) <> '')),
    CONSTRAINT chk_order_fill_identities_order CHECK ((BTRIM(exchange_order_id) <> '')),
    CONSTRAINT chk_order_fill_identities_trade CHECK ((BTRIM(exchange_trade_id) <> ''))
);


--
-- Name: spot_close_operations; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS spot_close_operations (
    session_id text NOT NULL,
    operation_id text NOT NULL,
    user_id bigint NOT NULL,
    portfolio_id bigint NOT NULL,
    strategy_id bigint NOT NULL,
    request_hash text NOT NULL,
    phase text DEFAULT 'planning'::text NOT NULL,
    status text DEFAULT 'planning'::text NOT NULL,
    failure_code text DEFAULT ''::text NOT NULL,
    failure_message text DEFAULT ''::text NOT NULL,
    reconciliation_run_id text DEFAULT ''::text NOT NULL,
    reconciliation_required boolean DEFAULT false NOT NULL,
    final_response_json jsonb,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT spot_close_operations_pkey PRIMARY KEY (session_id, operation_id),
    CONSTRAINT chk_spot_close_operation_identity CHECK (((BTRIM(session_id) <> '') AND (BTRIM(operation_id) <> ''))),
    CONSTRAINT chk_spot_close_operation_owner CHECK (((user_id > 0) AND (portfolio_id > 0) AND (strategy_id > 0))),
    CONSTRAINT chk_spot_close_operation_hash CHECK ((BTRIM(request_hash) <> '')),
    CONSTRAINT chk_spot_close_operation_status CHECK ((status = ANY (ARRAY['planning'::text, 'planned'::text, 'stopped'::text, 'stop_failed'::text])))
);


--
-- Name: spot_close_targets; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS spot_close_targets (
    session_id text NOT NULL,
    operation_id text NOT NULL,
    venue_id bigint NOT NULL,
    exchange smallint NOT NULL,
    market smallint NOT NULL,
    symbol text NOT NULL,
    base_asset text NOT NULL,
    planned_qty numeric(38,18),
    status text DEFAULT 'planning'::text NOT NULL,
    code text DEFAULT ''::text NOT NULL,
    message text DEFAULT ''::text NOT NULL,
    intent_id text DEFAULT ''::text NOT NULL,
    client_order_id text DEFAULT ''::text NOT NULL,
    attempt_id text DEFAULT ''::text NOT NULL,
    order_id text DEFAULT ''::text NOT NULL,
    exchange_order_id text DEFAULT ''::text NOT NULL,
    lease_generation bigint DEFAULT 0 NOT NULL,
    last_recovery_fact jsonb,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT spot_close_targets_pkey PRIMARY KEY (session_id, operation_id, venue_id, exchange, market, base_asset),
    CONSTRAINT fk_spot_close_targets_operation FOREIGN KEY (session_id, operation_id) REFERENCES spot_close_operations(session_id, operation_id) ON DELETE RESTRICT,
    CONSTRAINT chk_spot_close_target_route CHECK (((venue_id > 0) AND (exchange = 1) AND (market = 1) AND (BTRIM(symbol) <> '') AND (BTRIM(base_asset) <> ''))),
    CONSTRAINT chk_spot_close_target_qty CHECK (((planned_qty IS NULL) OR (planned_qty >= 0))),
    CONSTRAINT chk_spot_close_target_status CHECK ((status = ANY (ARRAY['planning'::text, 'planned'::text, 'sending'::text, 'submitted'::text, 'recovery_pending'::text, 'terminal'::text, 'failed'::text, 'already_closed'::text, 'unattempted'::text])))
);


--
-- Name: spot_order_admission_leases; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS spot_order_admission_leases (
    venue_id bigint NOT NULL,
    exchange smallint NOT NULL,
    market smallint NOT NULL,
    base_asset text NOT NULL,
    owner_session_id text NOT NULL,
    owner_operation_id text NOT NULL,
    generation bigint NOT NULL,
    state text DEFAULT 'active'::text NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT spot_order_admission_leases_pkey PRIMARY KEY (venue_id, exchange, market, base_asset),
    CONSTRAINT fk_spot_order_admission_lease_owner FOREIGN KEY (owner_session_id, owner_operation_id) REFERENCES spot_close_operations(session_id, operation_id) ON DELETE RESTRICT,
    CONSTRAINT chk_spot_order_admission_lease_route CHECK (((venue_id > 0) AND (exchange = 1) AND (market = 1) AND (BTRIM(base_asset) <> ''))),
    CONSTRAINT chk_spot_order_admission_lease_generation CHECK ((generation > 0)),
    CONSTRAINT chk_spot_order_admission_lease_state CHECK ((state = ANY (ARRAY['active'::text, 'blocking'::text])))
);


--
-- Name: order_lifecycle_events event_id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY order_lifecycle_events ALTER COLUMN event_id SET DEFAULT nextval('order_lifecycle_events_event_id_seq'::regclass);


--
-- Name: order_attempts order_attempts_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('order_attempts') AND conname = 'order_attempts_pkey'
) THEN
ALTER TABLE ONLY order_attempts
    ADD CONSTRAINT order_attempts_pkey PRIMARY KEY (attempt_id);
END IF;
END
$baseline$;


--
-- Name: order_fills order_fills_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('order_fills') AND conname = 'order_fills_pkey'
) THEN
ALTER TABLE ONLY order_fills
    ADD CONSTRAINT order_fills_pkey PRIMARY KEY ("time", fill_id);
END IF;
END
$baseline$;


--
-- Name: order_intents order_intents_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('order_intents') AND conname = 'order_intents_pkey'
) THEN
ALTER TABLE ONLY order_intents
    ADD CONSTRAINT order_intents_pkey PRIMARY KEY (intent_id);
END IF;
END
$baseline$;


--
-- Name: order_lifecycle_events order_lifecycle_events_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('order_lifecycle_events') AND conname = 'order_lifecycle_events_pkey'
) THEN
ALTER TABLE ONLY order_lifecycle_events
    ADD CONSTRAINT order_lifecycle_events_pkey PRIMARY KEY (event_id);
END IF;
END
$baseline$;


--
-- Name: orders orders_attempt_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('orders') AND conname = 'orders_attempt_id_key'
) THEN
ALTER TABLE ONLY orders
    ADD CONSTRAINT orders_attempt_id_key UNIQUE (attempt_id);
END IF;
END
$baseline$;


--
-- Name: orders orders_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('orders') AND conname = 'orders_pkey'
) THEN
ALTER TABLE ONLY orders
    ADD CONSTRAINT orders_pkey PRIMARY KEY (order_id);
END IF;
END
$baseline$;


--
-- Name: order_recovery_signals; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS order_recovery_signals (
    order_id text NOT NULL REFERENCES orders(order_id) ON DELETE CASCADE,
    exchange_trade_id text NOT NULL,
    venue_id bigint NOT NULL,
    exchange smallint NOT NULL,
    market smallint NOT NULL,
    symbol text NOT NULL,
    exchange_order_id text NOT NULL,
    event_type text NOT NULL CHECK ((event_type = 'liquidation'::text)),
    exchange_event_time timestamp with time zone NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    PRIMARY KEY (order_id, exchange_trade_id)
);


--
-- Name: idx_order_attempts_intent_time; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_order_attempts_intent_time ON order_attempts USING btree (intent_id, "time" DESC);


--
-- Name: idx_order_attempts_recovery_due; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_order_attempts_recovery_due ON order_attempts USING btree (next_recovery_at, recovery_deadline_at) WHERE (status = 5);


--
-- Name: idx_order_fills_intent_time; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_order_fills_intent_time ON order_fills USING btree (intent_id, "time" DESC);


--
-- Name: idx_order_fills_order_time; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_order_fills_order_time ON order_fills USING btree (order_id, "time" DESC);


--
-- Name: idx_order_fill_identities_order; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_order_fill_identities_order ON order_fill_identities USING btree (order_id, first_seen_at);


--
-- Name: idx_order_intents_session_time; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_order_intents_session_time ON order_intents USING btree (session_id, "time" DESC);


--
-- Name: idx_order_intents_user_time; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_order_intents_user_time ON order_intents USING btree (user_id, portfolio_id, "time" DESC);


--
-- Name: idx_order_intents_venue_time; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_order_intents_venue_time ON order_intents USING btree (venue_id, "time" DESC);


--
-- Name: idx_order_lifecycle_order; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_order_lifecycle_order ON order_lifecycle_events USING btree (order_id, event_id) WHERE (order_id IS NOT NULL);


--
-- Name: idx_order_lifecycle_session_cursor; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_order_lifecycle_session_cursor ON order_lifecycle_events USING btree (session_id, event_id) WHERE (session_id IS NOT NULL);


--
-- Name: idx_order_lifecycle_venue_time; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_order_lifecycle_venue_time ON order_lifecycle_events USING btree (venue_id, occurred_at DESC);


--
-- Name: idx_orders_exchange_order; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_orders_exchange_order ON orders USING btree (exchange_order_id) WHERE ((exchange_order_id IS NOT NULL) AND (exchange_order_id <> ''::text));


--
-- Name: idx_orders_intent_time; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_orders_intent_time ON orders USING btree (intent_id, "time" DESC);


--
-- Name: idx_orders_recovery_due; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_orders_recovery_due ON orders USING btree (next_check_at) WHERE (recovery_status = ANY (ARRAY['OPEN'::text, 'PARTIALLY_FILLED'::text, 'FILL_PENDING'::text, 'FEE_MISSING'::text, 'RECOVERING'::text]));


--
-- Name: idx_spot_close_operations_portfolio; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_spot_close_operations_portfolio ON spot_close_operations USING btree (portfolio_id, session_id, updated_at DESC);


--
-- Name: idx_spot_close_targets_intent; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_spot_close_targets_intent ON spot_close_targets USING btree (intent_id) WHERE (BTRIM(intent_id) <> '');


--
-- Name: idx_spot_close_targets_exchange_order; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_spot_close_targets_exchange_order ON spot_close_targets USING btree (venue_id, exchange, market, symbol, exchange_order_id) WHERE (BTRIM(exchange_order_id) <> '');


--
-- Name: idx_spot_order_admission_lease_owner; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_spot_order_admission_lease_owner ON spot_order_admission_leases USING btree (owner_session_id, owner_operation_id, generation);


--
-- Name: order_fills_time_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS order_fills_time_idx ON order_fills USING btree ("time" DESC);


--
-- Name: uidx_order_attempts_client_order; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX IF NOT EXISTS uidx_order_attempts_client_order ON order_attempts USING btree (client_order_id) WHERE ((client_order_id IS NOT NULL) AND (client_order_id <> ''::text));


--
-- Name: uidx_order_lifecycle_event_identity_route; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX IF NOT EXISTS uidx_order_lifecycle_event_identity_route ON order_lifecycle_events USING btree (venue_id, exchange, market, symbol, event_identity) WHERE ((symbol IS NOT NULL) AND (BTRIM(symbol) <> '') AND (event_identity IS NOT NULL));


--
-- Name: uidx_order_lifecycle_exchange_trade_route; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX IF NOT EXISTS uidx_order_lifecycle_exchange_trade_route ON order_lifecycle_events USING btree (venue_id, exchange, market, symbol, exchange_order_id, exchange_trade_id) WHERE ((symbol IS NOT NULL) AND (BTRIM(symbol) <> '') AND (exchange_order_id IS NOT NULL) AND (BTRIM(exchange_order_id) <> '') AND (exchange_trade_id IS NOT NULL) AND (BTRIM(exchange_trade_id) <> ''));


--
-- Name: order_fills ts_insert_blocker; Type: TRIGGER; Schema: public; Owner: -
--



--
-- Name: order_attempts order_attempts_intent_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('order_attempts') AND conname = 'order_attempts_intent_id_fkey'
) THEN
ALTER TABLE ONLY order_attempts
    ADD CONSTRAINT order_attempts_intent_id_fkey FOREIGN KEY (intent_id) REFERENCES order_intents(intent_id);
END IF;
END
$baseline$;


--
-- Name: order_fills order_fills_attempt_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('order_fills') AND conname = 'order_fills_attempt_id_fkey'
) THEN
ALTER TABLE ONLY order_fills
    ADD CONSTRAINT order_fills_attempt_id_fkey FOREIGN KEY (attempt_id) REFERENCES order_attempts(attempt_id);
END IF;
END
$baseline$;


--
-- Name: order_fills order_fills_intent_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('order_fills') AND conname = 'order_fills_intent_id_fkey'
) THEN
ALTER TABLE ONLY order_fills
    ADD CONSTRAINT order_fills_intent_id_fkey FOREIGN KEY (intent_id) REFERENCES order_intents(intent_id);
END IF;
END
$baseline$;


--
-- Name: order_fills order_fills_order_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('order_fills') AND conname = 'order_fills_order_id_fkey'
) THEN
ALTER TABLE ONLY order_fills
    ADD CONSTRAINT order_fills_order_id_fkey FOREIGN KEY (order_id) REFERENCES orders(order_id);
END IF;
END
$baseline$;


--
-- Name: orders orders_attempt_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('orders') AND conname = 'orders_attempt_id_fkey'
) THEN
ALTER TABLE ONLY orders
    ADD CONSTRAINT orders_attempt_id_fkey FOREIGN KEY (attempt_id) REFERENCES order_attempts(attempt_id);
END IF;
END
$baseline$;


--
-- Name: orders orders_intent_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('orders') AND conname = 'orders_intent_id_fkey'
) THEN
ALTER TABLE ONLY orders
    ADD CONSTRAINT orders_intent_id_fkey FOREIGN KEY (intent_id) REFERENCES order_intents(intent_id);
END IF;
END
$baseline$;


--
-- PostgreSQL database dump complete
--

-- Restore TimescaleDB metadata omitted by pg_dump's extension-owned catalog.
SELECT create_hypertable(
    'order_fills',
    'time',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);
