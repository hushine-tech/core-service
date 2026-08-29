
--
-- Name: timescaledb; Type: EXTENSION; Schema: -; Owner: -
--

CREATE EXTENSION IF NOT EXISTS timescaledb WITH SCHEMA public;


--
-- Name: EXTENSION timescaledb; Type: COMMENT; Schema: -; Owner: -
--

COMMENT ON EXTENSION timescaledb IS 'Enables scalable inserts and complex queries for time-series data (Community Edition)';


--
-- Name: pgcrypto; Type: EXTENSION; Schema: -; Owner: -
--

CREATE EXTENSION IF NOT EXISTS pgcrypto WITH SCHEMA public;


--
-- Name: EXTENSION pgcrypto; Type: COMMENT; Schema: -; Owner: -
--

COMMENT ON EXTENSION pgcrypto IS 'cryptographic functions';


SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: portfolios; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS portfolios (
    portfolio_id bigint NOT NULL,
    user_id bigint NOT NULL,
    name text NOT NULL,
    description text DEFAULT ''::text NOT NULL,
    environment smallint NOT NULL,
    status smallint DEFAULT 1 NOT NULL,
    total_value numeric(38,18) DEFAULT 0 NOT NULL,
    wallet_balance numeric(38,18) DEFAULT 0 NOT NULL,
    available_balance numeric(38,18) DEFAULT 0 NOT NULL,
    snapshot_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    state_updated_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    archived_at timestamp with time zone,
    archived_reason text DEFAULT ''::text NOT NULL,
    slippage_bps numeric(18,8) DEFAULT 0 NOT NULL,
    default_fee_rate numeric(18,8) DEFAULT 0.0004 NOT NULL,
    CONSTRAINT chk_portfolios_environment CHECK ((environment = ANY (ARRAY[0, 1, 2]))),
    CONSTRAINT chk_portfolios_status CHECK ((status = ANY (ARRAY[1, 2])))
);


--
-- Name: current_portfolio_snapshots; Type: VIEW; Schema: public; Owner: -
--

CREATE OR REPLACE VIEW current_portfolio_snapshots AS
 SELECT portfolio_id,
    user_id,
    environment,
    total_value,
    wallet_balance,
    available_balance,
    snapshot_json,
    state_updated_at,
    updated_at
   FROM portfolios;


--
-- Name: notification_channels; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS notification_channels (
    id bigint NOT NULL,
    user_id bigint NOT NULL,
    channel text NOT NULL,
    status text DEFAULT 'unbound'::text NOT NULL,
    target_id text,
    target_type text,
    target_label text,
    bind_code_hash text,
    bind_code_expires_at timestamp with time zone,
    bound_at timestamp with time zone,
    revoked_at timestamp with time zone,
    last_delivery_status text,
    last_delivery_error text,
    last_delivery_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT notification_channels_channel_check CHECK ((channel = 'telegram'::text)),
    CONSTRAINT notification_channels_status_check CHECK ((status = ANY (ARRAY['unbound'::text, 'pending'::text, 'bound'::text, 'revoked'::text])))
);


--
-- Name: notification_channels_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE IF NOT EXISTS notification_channels_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: notification_channels_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE notification_channels_id_seq OWNED BY notification_channels.id;


--
-- Name: notification_plans; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS notification_plans (
    plan_code text NOT NULL,
    notification_enabled boolean DEFAULT false NOT NULL,
    allow_system boolean DEFAULT false NOT NULL,
    allow_strategy boolean DEFAULT false NOT NULL,
    allow_custom boolean DEFAULT false NOT NULL,
    custom_rate_limit_per_minute integer DEFAULT 0 NOT NULL,
    custom_rate_limit_burst integer DEFAULT 0 NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT notification_plans_rate_limit_nonnegative CHECK (((custom_rate_limit_per_minute >= 0) AND (custom_rate_limit_burst >= 0)))
);


--
-- Name: notification_settings; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS notification_settings (
    user_id bigint NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    system_enabled boolean DEFAULT true NOT NULL,
    strategy_enabled boolean DEFAULT true NOT NULL,
    custom_enabled boolean DEFAULT true NOT NULL,
    last_delivery_status text,
    last_delivery_error text,
    last_delivery_at timestamp with time zone,
    last_test_message_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: portfolio_snapshots; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS portfolio_snapshots (
    "time" timestamp with time zone NOT NULL,
    portfolio_id bigint NOT NULL,
    user_id bigint NOT NULL,
    environment smallint NOT NULL,
    total_value numeric(38,18) DEFAULT 0 NOT NULL,
    wallet_balance numeric(38,18) DEFAULT 0 NOT NULL,
    available_balance numeric(38,18) DEFAULT 0 NOT NULL,
    snapshot_reason smallint NOT NULL,
    strategy_id bigint,
    session_id text,
    snapshot_json jsonb DEFAULT '{}'::jsonb NOT NULL
);


--
-- Name: portfolio_strategies; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS portfolio_strategies (
    portfolio_id bigint NOT NULL,
    strategy_id bigint NOT NULL,
    active boolean DEFAULT false NOT NULL,
    mounted_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: portfolios_portfolio_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE IF NOT EXISTS portfolios_portfolio_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: portfolios_portfolio_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE portfolios_portfolio_id_seq OWNED BY portfolios.portfolio_id;


--
-- Name: reconciliation_runs; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS reconciliation_runs (
    "time" timestamp with time zone NOT NULL,
    run_id text NOT NULL,
    portfolio_id bigint NOT NULL,
    user_id bigint NOT NULL,
    session_id text DEFAULT ''::text NOT NULL,
    strategy_id bigint,
    environment smallint NOT NULL,
    snapshot_reason smallint NOT NULL,
    run_type text NOT NULL,
    hard_pass boolean NOT NULL,
    soft_pass boolean NOT NULL,
    portfolio_diff_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    venue_diffs_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    repair_source text DEFAULT ''::text NOT NULL,
    repair_status text DEFAULT 'compare_only'::text NOT NULL,
    repaired_identities_json jsonb DEFAULT '[]'::jsonb NOT NULL,
    CONSTRAINT chk_reconciliation_runs_repair_source CHECK (repair_source IN ('', 'user_stream_reconnect', 'order_event', 'periodic', 'accepted_timeout', 'stop_close')),
    CONSTRAINT chk_reconciliation_runs_repair_status CHECK (repair_status IN ('compare_only', 'pending', 'succeeded', 'failed'))
);


--
-- Name: session_venues; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS session_venues (
    session_id text NOT NULL,
    venue_id bigint NOT NULL,
    portfolio_id bigint NOT NULL,
    user_id bigint NOT NULL,
    exchange smallint NOT NULL,
    market smallint NOT NULL,
    environment smallint NOT NULL,
    display_name text DEFAULT ''::text NOT NULL,
    api_key text NOT NULL,
    credential_fingerprint text DEFAULT ''::text NOT NULL,
    margin_mode smallint NOT NULL,
    position_mode smallint NOT NULL,
    venue_status smallint NOT NULL,
    captured_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: strategies; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS strategies (
    strategy_id bigint NOT NULL,
    name character varying(200) NOT NULL,
    version character varying(20) NOT NULL,
    description character varying(2000) DEFAULT ''::character varying NOT NULL,
    code text NOT NULL,
    archived boolean DEFAULT false NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    user_id bigint NOT NULL,
    runtime_version text DEFAULT '1.0.0'::text NOT NULL,
    runtime_profile text DEFAULT 'platform-python-3.13'::text NOT NULL
);


--
-- Name: strategies_strategy_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE IF NOT EXISTS strategies_strategy_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: strategies_strategy_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE strategies_strategy_id_seq OWNED BY strategies.strategy_id;


--
-- Name: strategy_indicator_chunks; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS strategy_indicator_chunks (
    session_id text NOT NULL,
    stream_key text NOT NULL,
    indicator_key text NOT NULL,
    chunk_index integer NOT NULL,
    start_sequence bigint NOT NULL,
    end_sequence bigint NOT NULL,
    start_time_ms bigint NOT NULL,
    end_time_ms bigint NOT NULL,
    interval_ms bigint NOT NULL,
    count integer NOT NULL,
    times_ms bigint[] NOT NULL,
    scalar_values double precision[] DEFAULT '{}'::double precision[] NOT NULL,
    markers_json jsonb DEFAULT '[]'::jsonb NOT NULL,
    revision bigint NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    finalized boolean DEFAULT false NOT NULL,
    protocol_version smallint DEFAULT 2 NOT NULL,
    CONSTRAINT chk_strategy_indicator_chunks_chunk_index CHECK ((chunk_index >= 0)),
    CONSTRAINT chk_strategy_indicator_chunks_start_sequence_nonnegative CHECK ((start_sequence >= 0)),
    CONSTRAINT chk_strategy_indicator_chunks_end_sequence_order CHECK ((end_sequence >= start_sequence)),
    CONSTRAINT chk_strategy_indicator_chunks_start_time_positive CHECK ((start_time_ms > 0)),
    CONSTRAINT chk_strategy_indicator_chunks_end_time_positive CHECK ((end_time_ms > 0)),
    CONSTRAINT chk_strategy_indicator_chunks_interval_positive CHECK ((interval_ms > 0)),
    CONSTRAINT chk_strategy_indicator_chunks_revision_positive CHECK ((revision > 0)),
    CONSTRAINT chk_strategy_indicator_chunks_count CHECK (((count > 0) AND (count <= 1024))),
    CONSTRAINT chk_strategy_indicator_chunks_sequence CHECK (((start_sequence = ((chunk_index)::bigint * 1024)) AND (end_sequence = ((start_sequence + count) - 1)))),
    CONSTRAINT chk_strategy_indicator_chunks_times CHECK (((cardinality(times_ms) = count) AND (array_ndims(times_ms) = 1) AND (array_lower(times_ms, 1) = 1) AND (array_upper(times_ms, 1) = count) AND (start_time_ms = times_ms[1]) AND (end_time_ms = times_ms[count]))),
    CONSTRAINT chk_strategy_indicator_chunks_revision CHECK ((revision = count)),
    CONSTRAINT chk_strategy_indicator_chunks_markers_array CHECK ((jsonb_typeof(markers_json) = 'array'::text)),
    CONSTRAINT chk_strategy_indicator_chunks_protocol CHECK ((protocol_version = 2))
);


--
-- Name: strategy_indicator_definitions; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS strategy_indicator_definitions (
    session_id text NOT NULL,
    strategy_id bigint DEFAULT 0 NOT NULL,
    stream_key text NOT NULL,
    indicator_key text NOT NULL,
    name text DEFAULT ''::text NOT NULL,
    type text NOT NULL,
    pane text NOT NULL,
    color text DEFAULT ''::text NOT NULL,
    unit text DEFAULT ''::text NOT NULL,
    description text DEFAULT ''::text NOT NULL,
    config_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    protocol_version smallint DEFAULT 2 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT chk_strategy_indicator_definitions_type CHECK ((type = ANY (ARRAY['line'::text, 'histogram'::text, 'marker'::text]))),
    CONSTRAINT chk_strategy_indicator_definitions_config_object CHECK ((jsonb_typeof(config_json) = 'object'::text)),
    CONSTRAINT chk_strategy_indicator_definitions_protocol CHECK ((protocol_version = 2))
);


--
-- Name: strategy_sessions; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS strategy_sessions (
    session_id text NOT NULL,
    portfolio_id bigint NOT NULL,
    user_id bigint NOT NULL,
    strategy_id bigint,
    environment smallint NOT NULL,
    status smallint NOT NULL,
    "interval" text DEFAULT ''::text NOT NULL,
    start_time_ms bigint,
    end_time_ms bigint,
    bars_processed integer DEFAULT 0 NOT NULL,
    error text DEFAULT ''::text NOT NULL,
    error_code text DEFAULT ''::text NOT NULL,
    error_message text DEFAULT ''::text NOT NULL,
    error_detail_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    runtime_id text DEFAULT ''::text NOT NULL,
    runtime_source text DEFAULT ''::text NOT NULL,
    runtime_name text DEFAULT ''::text NOT NULL,
    session_type text DEFAULT ''::text NOT NULL,
    runtime_version text DEFAULT ''::text NOT NULL,
    session_name text DEFAULT ''::text NOT NULL,
    indicator_finalization_pending boolean DEFAULT false NOT NULL,
    started_at timestamp with time zone,
    completed_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT chk_strategy_sessions_environment CHECK ((environment = ANY (ARRAY[0, 1, 2]))),
    CONSTRAINT chk_strategy_sessions_status CHECK ((status = ANY (ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9, 10])))
);


--
-- Name: users; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS users (
    id bigint NOT NULL,
    username text NOT NULL,
    password_hash text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    plan_code text DEFAULT 'pro'::text NOT NULL
);


--
-- Name: users_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE IF NOT EXISTS users_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: users_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE users_id_seq OWNED BY users.id;


--
-- Name: venue_events; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS venue_events (
    event_id bigint NOT NULL,
    venue_id bigint NOT NULL,
    portfolio_id bigint,
    user_id bigint NOT NULL,
    event_type smallint NOT NULL,
    reason text DEFAULT ''::text NOT NULL,
    detail_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: venue_events_event_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE IF NOT EXISTS venue_events_event_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: venue_events_event_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE venue_events_event_id_seq OWNED BY venue_events.event_id;


--
-- Name: venue_wallet_states; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS venue_wallet_states (
    venue_id bigint NOT NULL,
    portfolio_id bigint,
    user_id bigint NOT NULL,
    exchange smallint NOT NULL,
    environment smallint NOT NULL,
    market smallint NOT NULL,
    total_value numeric(38,18) DEFAULT 0 NOT NULL,
    wallet_balance numeric(38,18) DEFAULT 0 NOT NULL,
    available_balance numeric(38,18) DEFAULT 0 NOT NULL,
    snapshot_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT chk_venue_wallet_states_environment CHECK ((environment = ANY (ARRAY[0, 1, 2]))),
    CONSTRAINT chk_venue_wallet_states_exchange CHECK ((exchange = ANY (ARRAY[1, 2]))),
    CONSTRAINT chk_venue_wallet_states_market CHECK ((market = ANY (ARRAY[1, 2, 3])))
);


--
-- Name: venues; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS venues (
    venue_id bigint NOT NULL,
    user_id bigint NOT NULL,
    portfolio_id bigint,
    exchange smallint NOT NULL,
    market smallint NOT NULL,
    environment smallint NOT NULL,
    status smallint DEFAULT 1 NOT NULL,
    display_name text DEFAULT ''::text NOT NULL,
    description text DEFAULT ''::text NOT NULL,
    api_key text NOT NULL,
    credential_info text DEFAULT ''::text NOT NULL,
    credential_key_version text DEFAULT 'v1'::text NOT NULL,
    credential_fingerprint text DEFAULT ''::text NOT NULL,
    margin_mode smallint DEFAULT 0 NOT NULL,
    position_mode smallint DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    last_used_at timestamp with time zone,
    archived_at timestamp with time zone,
    archived_reason text DEFAULT ''::text NOT NULL,
    CONSTRAINT chk_venues_credentials_by_environment CHECK ((((environment = 0) AND (api_key ~ '^sim_btv_[0-9a-f]{32}$'::text) AND (credential_info = ''::text) AND (credential_key_version = 'synthetic'::text) AND (credential_fingerprint = ''::text)) OR ((environment = ANY (ARRAY[1, 2])) AND (api_key <> ''::text) AND (credential_info <> ''::text) AND (credential_key_version <> 'synthetic'::text)))),
    CONSTRAINT chk_venues_environment CHECK ((environment = ANY (ARRAY[0, 1, 2]))),
    CONSTRAINT chk_venues_exchange CHECK ((exchange = ANY (ARRAY[1, 2]))),
    CONSTRAINT chk_venues_margin_mode CHECK ((margin_mode = ANY (ARRAY[0, 1, 2]))),
    CONSTRAINT chk_venues_market CHECK ((market = ANY (ARRAY[1, 2, 3]))),
    CONSTRAINT chk_venues_perp_modes CHECK (((market <> 2) OR ((margin_mode = ANY (ARRAY[1, 2])) AND (position_mode = ANY (ARRAY[1, 2]))))),
    CONSTRAINT chk_venues_position_mode CHECK ((position_mode = ANY (ARRAY[0, 1, 2]))),
    CONSTRAINT chk_venues_spot_modes CHECK (((market <> 1) OR ((margin_mode = 0) AND (position_mode = 0)))),
    CONSTRAINT chk_venues_status CHECK ((status = ANY (ARRAY[1, 2, 3, 4])))
);


--
-- Name: venues_venue_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE IF NOT EXISTS venues_venue_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: venues_venue_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE venues_venue_id_seq OWNED BY venues.venue_id;


--
-- Name: notification_channels id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY notification_channels ALTER COLUMN id SET DEFAULT nextval('notification_channels_id_seq'::regclass);


--
-- Name: portfolios portfolio_id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY portfolios ALTER COLUMN portfolio_id SET DEFAULT nextval('portfolios_portfolio_id_seq'::regclass);


--
-- Name: strategies strategy_id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY strategies ALTER COLUMN strategy_id SET DEFAULT nextval('strategies_strategy_id_seq'::regclass);


--
-- Name: users id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY users ALTER COLUMN id SET DEFAULT nextval('users_id_seq'::regclass);


--
-- Name: venue_events event_id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY venue_events ALTER COLUMN event_id SET DEFAULT nextval('venue_events_event_id_seq'::regclass);


--
-- Name: venues venue_id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY venues ALTER COLUMN venue_id SET DEFAULT nextval('venues_venue_id_seq'::regclass);


--
-- Name: notification_channels notification_channels_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('notification_channels') AND conname = 'notification_channels_pkey'
) THEN
ALTER TABLE ONLY notification_channels
    ADD CONSTRAINT notification_channels_pkey PRIMARY KEY (id);
END IF;
END
$baseline$;


--
-- Name: notification_channels notification_channels_user_channel_unique; Type: CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('notification_channels') AND conname = 'notification_channels_user_channel_unique'
) THEN
ALTER TABLE ONLY notification_channels
    ADD CONSTRAINT notification_channels_user_channel_unique UNIQUE (user_id, channel);
END IF;
END
$baseline$;


--
-- Name: notification_plans notification_plans_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('notification_plans') AND conname = 'notification_plans_pkey'
) THEN
ALTER TABLE ONLY notification_plans
    ADD CONSTRAINT notification_plans_pkey PRIMARY KEY (plan_code);
END IF;
END
$baseline$;


--
-- Name: notification_settings notification_settings_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('notification_settings') AND conname = 'notification_settings_pkey'
) THEN
ALTER TABLE ONLY notification_settings
    ADD CONSTRAINT notification_settings_pkey PRIMARY KEY (user_id);
END IF;
END
$baseline$;


--
-- Name: portfolio_strategies portfolio_strategies_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('portfolio_strategies') AND conname = 'portfolio_strategies_pkey'
) THEN
ALTER TABLE ONLY portfolio_strategies
    ADD CONSTRAINT portfolio_strategies_pkey PRIMARY KEY (portfolio_id, strategy_id);
END IF;
END
$baseline$;


--
-- Name: portfolios portfolios_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('portfolios') AND conname = 'portfolios_pkey'
) THEN
ALTER TABLE ONLY portfolios
    ADD CONSTRAINT portfolios_pkey PRIMARY KEY (portfolio_id);
END IF;
END
$baseline$;


--
-- Name: reconciliation_runs reconciliation_runs_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('reconciliation_runs') AND conname = 'reconciliation_runs_pkey'
) THEN
ALTER TABLE ONLY reconciliation_runs
    ADD CONSTRAINT reconciliation_runs_pkey PRIMARY KEY ("time", run_id);
END IF;
END
$baseline$;


--
-- Name: session_venues session_venues_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('session_venues') AND conname = 'session_venues_pkey'
) THEN
ALTER TABLE ONLY session_venues
    ADD CONSTRAINT session_venues_pkey PRIMARY KEY (session_id, venue_id);
END IF;
END
$baseline$;


--
-- Name: strategies strategies_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('strategies') AND conname = 'strategies_pkey'
) THEN
ALTER TABLE ONLY strategies
    ADD CONSTRAINT strategies_pkey PRIMARY KEY (strategy_id);
END IF;
END
$baseline$;


--
-- Name: strategy_indicator_chunks strategy_indicator_chunks_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('strategy_indicator_chunks') AND conname = 'strategy_indicator_chunks_pkey'
) THEN
ALTER TABLE ONLY strategy_indicator_chunks
    ADD CONSTRAINT strategy_indicator_chunks_pkey PRIMARY KEY (session_id, stream_key, indicator_key, chunk_index);
END IF;
END
$baseline$;


--
-- Name: strategy_indicator_definitions strategy_indicator_definitions_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('strategy_indicator_definitions') AND conname = 'strategy_indicator_definitions_pkey'
) THEN
ALTER TABLE ONLY strategy_indicator_definitions
    ADD CONSTRAINT strategy_indicator_definitions_pkey PRIMARY KEY (session_id, stream_key, indicator_key);
END IF;
END
$baseline$;


--
-- Name: strategy_sessions strategy_sessions_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('strategy_sessions') AND conname = 'strategy_sessions_pkey'
) THEN
ALTER TABLE ONLY strategy_sessions
    ADD CONSTRAINT strategy_sessions_pkey PRIMARY KEY (session_id);
END IF;
END
$baseline$;

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('strategy_indicator_definitions')
      AND conname = 'strategy_indicator_definitions_session_id_fkey'
) THEN
ALTER TABLE ONLY strategy_indicator_definitions
    ADD CONSTRAINT strategy_indicator_definitions_session_id_fkey
    FOREIGN KEY (session_id) REFERENCES strategy_sessions(session_id) ON DELETE CASCADE;
END IF;
END
$baseline$;

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('strategy_indicator_chunks')
      AND conname = 'strategy_indicator_chunks_definition_fkey'
) THEN
ALTER TABLE ONLY strategy_indicator_chunks
    ADD CONSTRAINT strategy_indicator_chunks_definition_fkey
    FOREIGN KEY (session_id, stream_key, indicator_key)
    REFERENCES strategy_indicator_definitions(session_id, stream_key, indicator_key)
    ON DELETE CASCADE;
END IF;
END
$baseline$;


--
-- Name: portfolios uq_portfolios_user_name; Type: CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('portfolios') AND conname = 'uq_portfolios_user_name'
) THEN
ALTER TABLE ONLY portfolios
    ADD CONSTRAINT uq_portfolios_user_name UNIQUE (user_id, name);
END IF;
END
$baseline$;


--
-- Name: users users_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('users') AND conname = 'users_pkey'
) THEN
ALTER TABLE ONLY users
    ADD CONSTRAINT users_pkey PRIMARY KEY (id);
END IF;
END
$baseline$;


--
-- Name: venue_events venue_events_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('venue_events') AND conname = 'venue_events_pkey'
) THEN
ALTER TABLE ONLY venue_events
    ADD CONSTRAINT venue_events_pkey PRIMARY KEY (event_id);
END IF;
END
$baseline$;


--
-- Name: venue_wallet_states venue_wallet_states_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('venue_wallet_states') AND conname = 'venue_wallet_states_pkey'
) THEN
ALTER TABLE ONLY venue_wallet_states
    ADD CONSTRAINT venue_wallet_states_pkey PRIMARY KEY (venue_id);
END IF;
END
$baseline$;


--
-- Name: venues venues_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('venues') AND conname = 'venues_pkey'
) THEN
ALTER TABLE ONLY venues
    ADD CONSTRAINT venues_pkey PRIMARY KEY (venue_id);
END IF;
END
$baseline$;


--
-- Name: idx_notification_channels_bind_code_expires_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_notification_channels_bind_code_expires_at ON notification_channels USING btree (bind_code_expires_at) WHERE (bind_code_hash IS NOT NULL);


--
-- Name: idx_notification_channels_bind_code_hash; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_notification_channels_bind_code_hash ON notification_channels USING btree (bind_code_hash) WHERE (bind_code_hash IS NOT NULL);


--
-- Name: idx_portfolio_snapshots_portfolio_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_portfolio_snapshots_portfolio_id ON portfolio_snapshots USING btree (portfolio_id, "time" DESC);


--
-- Name: idx_portfolio_snapshots_session_time; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_portfolio_snapshots_session_time ON portfolio_snapshots USING btree (session_id, "time" DESC);


--
-- Name: idx_reconciliation_runs_session_time; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_reconciliation_runs_session_time ON reconciliation_runs USING btree (session_id, "time" DESC);


--
-- Name: idx_strategies_user_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_strategies_user_id ON strategies USING btree (user_id);


--
-- Name: idx_strategies_user_name_version; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX IF NOT EXISTS idx_strategies_user_name_version ON strategies USING btree (user_id, name, version);


--
-- Name: idx_strategy_indicator_chunks_finalized; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_strategy_indicator_chunks_finalized ON strategy_indicator_chunks USING btree (session_id, stream_key, indicator_key, finalized);


--
-- Name: idx_strategy_indicator_chunks_window; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_strategy_indicator_chunks_window ON strategy_indicator_chunks USING btree (session_id, stream_key, indicator_key, start_time_ms, end_time_ms);


--
-- Name: idx_strategy_indicator_definitions_session; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_strategy_indicator_definitions_session ON strategy_indicator_definitions USING btree (session_id, stream_key);


--
-- Name: idx_strategy_sessions_user_created; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_strategy_sessions_user_created ON strategy_sessions USING btree (user_id, created_at DESC);


--
-- Name: idx_users_plan_code; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_users_plan_code ON users USING btree (plan_code);


--
-- Name: idx_users_username; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX IF NOT EXISTS idx_users_username ON users USING btree (username);


--
-- Name: idx_venue_events_venue_time; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_venue_events_venue_time ON venue_events USING btree (venue_id, created_at DESC);


--
-- Name: idx_venue_wallet_states_portfolio; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS idx_venue_wallet_states_portfolio ON venue_wallet_states USING btree (portfolio_id, venue_id);


--
-- Name: portfolio_snapshots_time_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS portfolio_snapshots_time_idx ON portfolio_snapshots USING btree ("time" DESC);


--
-- Name: reconciliation_runs_time_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX IF NOT EXISTS reconciliation_runs_time_idx ON reconciliation_runs USING btree ("time" DESC);


--
-- Name: uidx_portfolio_strategies_active; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX IF NOT EXISTS uidx_portfolio_strategies_active ON portfolio_strategies USING btree (portfolio_id) WHERE (active = true);


--
-- Name: uidx_venues_active_portfolio_market; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX IF NOT EXISTS uidx_venues_active_portfolio_market ON venues USING btree (portfolio_id, exchange, market) WHERE ((portfolio_id IS NOT NULL) AND (status = 1));


--
-- Name: uidx_venues_api_key_scope; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX IF NOT EXISTS uidx_venues_api_key_scope ON venues USING btree (exchange, environment, market, api_key);


--
-- Name: uq_strategy_sessions_active_portfolio; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX IF NOT EXISTS uq_strategy_sessions_active_portfolio ON strategy_sessions USING btree (portfolio_id) WHERE (status = ANY (ARRAY[3, 4]));


--
-- Name: portfolio_snapshots ts_insert_blocker; Type: TRIGGER; Schema: public; Owner: -
--



--
-- Name: reconciliation_runs ts_insert_blocker; Type: TRIGGER; Schema: public; Owner: -
--



--
-- Name: portfolio_strategies portfolio_strategies_portfolio_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('portfolio_strategies') AND conname = 'portfolio_strategies_portfolio_id_fkey'
) THEN
ALTER TABLE ONLY portfolio_strategies
    ADD CONSTRAINT portfolio_strategies_portfolio_id_fkey FOREIGN KEY (portfolio_id) REFERENCES portfolios(portfolio_id) ON DELETE CASCADE;
END IF;
END
$baseline$;


--
-- Name: portfolio_strategies portfolio_strategies_strategy_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('portfolio_strategies') AND conname = 'portfolio_strategies_strategy_id_fkey'
) THEN
ALTER TABLE ONLY portfolio_strategies
    ADD CONSTRAINT portfolio_strategies_strategy_id_fkey FOREIGN KEY (strategy_id) REFERENCES strategies(strategy_id);
END IF;
END
$baseline$;


--
-- Name: session_venues session_venues_session_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('session_venues') AND conname = 'session_venues_session_id_fkey'
) THEN
ALTER TABLE ONLY session_venues
    ADD CONSTRAINT session_venues_session_id_fkey FOREIGN KEY (session_id) REFERENCES strategy_sessions(session_id) ON DELETE CASCADE;
END IF;
END
$baseline$;


--
-- Name: venue_events venue_events_venue_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('venue_events') AND conname = 'venue_events_venue_id_fkey'
) THEN
ALTER TABLE ONLY venue_events
    ADD CONSTRAINT venue_events_venue_id_fkey FOREIGN KEY (venue_id) REFERENCES venues(venue_id) ON DELETE CASCADE;
END IF;
END
$baseline$;


--
-- Name: venue_wallet_states venue_wallet_states_portfolio_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('venue_wallet_states') AND conname = 'venue_wallet_states_portfolio_id_fkey'
) THEN
ALTER TABLE ONLY venue_wallet_states
    ADD CONSTRAINT venue_wallet_states_portfolio_id_fkey FOREIGN KEY (portfolio_id) REFERENCES portfolios(portfolio_id) ON DELETE SET NULL;
END IF;
END
$baseline$;


--
-- Name: venue_wallet_states venue_wallet_states_venue_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('venue_wallet_states') AND conname = 'venue_wallet_states_venue_id_fkey'
) THEN
ALTER TABLE ONLY venue_wallet_states
    ADD CONSTRAINT venue_wallet_states_venue_id_fkey FOREIGN KEY (venue_id) REFERENCES venues(venue_id) ON DELETE CASCADE;
END IF;
END
$baseline$;


--
-- Name: venues venues_portfolio_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

DO $baseline$
BEGIN
IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = to_regclass('venues') AND conname = 'venues_portfolio_id_fkey'
) THEN
ALTER TABLE ONLY venues
    ADD CONSTRAINT venues_portfolio_id_fkey FOREIGN KEY (portfolio_id) REFERENCES portfolios(portfolio_id) ON DELETE SET NULL;
END IF;
END
$baseline$;


--
-- Name: spot_session_risk_facts; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS spot_session_risk_facts (
    snapshot_id text PRIMARY KEY,
    session_id text NOT NULL,
    portfolio_id bigint NOT NULL,
    venue_id bigint NOT NULL,
    user_id bigint NOT NULL,
    exchange smallint NOT NULL,
    environment smallint NOT NULL,
    market smallint NOT NULL,
    symbol text NOT NULL,
    captured_at timestamp with time zone NOT NULL,
    facts_json jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT chk_spot_session_risk_facts_environment CHECK (environment = ANY (ARRAY[0, 1, 2])),
    CONSTRAINT chk_spot_session_risk_facts_market CHECK (market = 1),
    CONSTRAINT uq_spot_session_risk_facts_route UNIQUE (session_id, venue_id, exchange, market, symbol)
);


--
-- Name: strategy_launch_operations; Type: TABLE; Schema: public; Owner: -
--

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
    CONSTRAINT strategy_launch_operations_user_id_fkey FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE RESTRICT,
    CONSTRAINT strategy_launch_operations_portfolio_id_fkey FOREIGN KEY (portfolio_id) REFERENCES portfolios(portfolio_id) ON DELETE RESTRICT,
    CONSTRAINT chk_strategy_launch_operations_identity CHECK (btrim(operation_id) <> ''),
    CONSTRAINT chk_strategy_launch_operations_environment CHECK (environment IN (0, 1, 2)),
    CONSTRAINT chk_strategy_launch_operations_state CHECK (state IN ('applying', 'committed', 'failed', 'recovery_required')),
    CONSTRAINT chk_strategy_launch_operations_error_detail CHECK (jsonb_typeof(primary_error_detail_json) = 'object')
);


--
-- Name: strategy_leverage_apply_attempts; Type: TABLE; Schema: public; Owner: -
--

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
    CONSTRAINT strategy_leverage_apply_attempts_operation_id_fkey FOREIGN KEY (operation_id) REFERENCES strategy_launch_operations(operation_id) ON DELETE CASCADE,
    CONSTRAINT strategy_leverage_apply_attempts_venue_id_fkey FOREIGN KEY (venue_id) REFERENCES venues(venue_id) ON DELETE RESTRICT,
    CONSTRAINT uq_strategy_leverage_apply_attempts_target UNIQUE (operation_id, venue_id, market, symbol),
    CONSTRAINT chk_strategy_leverage_apply_attempts_ordinal CHECK (ordinal >= 0),
    CONSTRAINT chk_strategy_leverage_apply_attempts_route CHECK (
        exchange IN (1, 2)
        AND environment IN (0, 1, 2)
        AND market IN (2, 3)
        AND symbol = upper(btrim(symbol))
        AND symbol <> ''
    ),
    CONSTRAINT chk_strategy_leverage_apply_attempts_values CHECK (
        target_leverage > 0
        AND (previous_leverage IS NULL OR previous_leverage > 0)
        AND (confirmed_leverage IS NULL OR confirmed_leverage > 0)
    ),
    CONSTRAINT chk_strategy_leverage_apply_attempts_apply_status CHECK (apply_status IN (
        'pending', 'unchanged', 'confirmed', 'set_failed', 'confirm_failed', 'unknown'
    )),
    CONSTRAINT chk_strategy_leverage_apply_attempts_rollback_status CHECK (rollback_status IN (
        'not_required', 'pending', 'rolled_back', 'rollback_failed', 'unknown'
    ))
);


--
-- Name: strategy_target_admissions; Type: TABLE; Schema: public; Owner: -
--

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
    PRIMARY KEY (operation_id, exchange, environment, credential_fingerprint, market, symbol),
    CONSTRAINT strategy_target_admissions_operation_id_fkey FOREIGN KEY (operation_id) REFERENCES strategy_launch_operations(operation_id) ON DELETE CASCADE,
    CONSTRAINT strategy_target_admissions_venue_id_fkey FOREIGN KEY (venue_id) REFERENCES venues(venue_id) ON DELETE RESTRICT,
    CONSTRAINT strategy_target_admissions_session_id_fkey FOREIGN KEY (session_id) REFERENCES strategy_sessions(session_id) ON DELETE SET NULL,
    CONSTRAINT chk_strategy_target_admissions_route CHECK (
        exchange IN (1, 2)
        AND environment IN (1, 2)
        AND market IN (2, 3)
        AND btrim(credential_fingerprint) <> ''
        AND symbol = upper(btrim(symbol))
        AND symbol <> ''
    ),
    CONSTRAINT chk_strategy_target_admissions_state CHECK (state IN ('active', 'recovery_required', 'released')),
    CONSTRAINT chk_strategy_target_admissions_release CHECK (
        (state = 'released' AND released_at IS NOT NULL)
        OR (state <> 'released' AND released_at IS NULL)
    ),
    CONSTRAINT chk_strategy_target_admissions_lease CHECK (
        (state = 'active' AND (
            (session_id IS NULL AND lease_expires_at IS NOT NULL)
            OR (session_id IS NOT NULL AND lease_expires_at IS NULL)
        ))
        OR (state <> 'active' AND lease_expires_at IS NULL)
    )
);


--
-- Name: strategy_session_target_facts; Type: TABLE; Schema: public; Owner: -
--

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
    required_margin_mode text NOT NULL,
    confirmed_margin_mode text NOT NULL,
    required_position_mode text NOT NULL,
    confirmed_position_mode text NOT NULL,
    confirmed_at timestamp with time zone NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    PRIMARY KEY (session_id, venue_id, market, symbol),
    CONSTRAINT strategy_session_target_facts_session_id_fkey FOREIGN KEY (session_id) REFERENCES strategy_sessions(session_id) ON DELETE CASCADE,
    CONSTRAINT strategy_session_target_facts_session_venue_fkey FOREIGN KEY (session_id, venue_id) REFERENCES session_venues(session_id, venue_id) ON DELETE CASCADE,
    CONSTRAINT chk_strategy_session_target_facts_route CHECK (
        exchange IN (1, 2)
        AND environment IN (0, 1, 2)
        AND market IN (2, 3)
        AND symbol = upper(btrim(symbol))
        AND symbol <> ''
    ),
    CONSTRAINT chk_strategy_session_target_facts_values CHECK (
        effective_leverage > 0
        AND confirmed_leverage > 0
        AND (previous_leverage IS NULL OR previous_leverage > 0)
    ),
    CONSTRAINT chk_strategy_session_target_facts_required_margin_mode CHECK (required_margin_mode IN ('cross', 'isolated')),
    CONSTRAINT chk_strategy_session_target_facts_confirmed_margin_mode CHECK (confirmed_margin_mode IN ('cross', 'isolated')),
    CONSTRAINT chk_strategy_session_target_facts_required_position_mode CHECK (required_position_mode IN ('one_way', 'hedge')),
    CONSTRAINT chk_strategy_session_target_facts_confirmed_position_mode CHECK (confirmed_position_mode IN ('one_way', 'hedge')),
    CONSTRAINT chk_strategy_session_target_facts_source CHECK (leverage_source IN (
        'order_target', 'strategy_default', 'platform_default'
    ))
);


--
-- Name: venue_income_entries; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS venue_income_entries (
    income_entry_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    session_id TEXT NOT NULL,
    venue_id BIGINT NOT NULL,
    income_type TEXT NOT NULL,
    source TEXT NOT NULL,
    external_transaction_id TEXT,
    settlement_key TEXT NOT NULL,
    symbol TEXT NOT NULL,
    asset TEXT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    calculated_amount NUMERIC(38,18) NOT NULL,
    exchange_amount NUMERIC(38,18),
    applied_amount NUMERIC(38,18) NOT NULL,
    reconciliation_delta NUMERIC(38,18) NOT NULL,
    calculation_details JSONB NOT NULL DEFAULT '[]'::jsonb,
    raw_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    status TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT venue_income_entries_session_venue_fkey
      FOREIGN KEY (session_id, venue_id)
      REFERENCES session_venues(session_id, venue_id) ON DELETE CASCADE,
    CONSTRAINT chk_venue_income_source CHECK (source IN ('exchange', 'backtest')),
    CONSTRAINT chk_venue_income_status CHECK (status IN ('pending_actual', 'confirmed', 'calculated')),
    CONSTRAINT chk_venue_income_details_array CHECK (jsonb_typeof(calculation_details) = 'array'),
    CONSTRAINT chk_venue_income_raw_object CHECK (jsonb_typeof(raw_payload) = 'object')
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_venue_income_external_transaction
ON venue_income_entries (venue_id, income_type, external_transaction_id)
WHERE external_transaction_id IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS uq_venue_income_settlement
ON venue_income_entries (session_id, venue_id, income_type, settlement_key);

CREATE INDEX IF NOT EXISTS idx_venue_income_session_delivery
ON venue_income_entries (session_id, income_entry_id);

CREATE INDEX IF NOT EXISTS idx_venue_income_route_time
ON venue_income_entries (venue_id, income_type, occurred_at);


--
-- Name: strategy_leverage_notification_outbox; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE IF NOT EXISTS strategy_leverage_notification_outbox (
    dedupe_key text PRIMARY KEY,
    operation_id text NOT NULL UNIQUE,
    user_id bigint NOT NULL,
    portfolio_id bigint NOT NULL,
    event_type text NOT NULL,
    affected_symbols text[] NOT NULL,
    status text DEFAULT 'pending'::text NOT NULL,
    claim_token text DEFAULT ''::text NOT NULL,
    attempt_count integer DEFAULT 0 NOT NULL,
    next_attempt_at timestamp with time zone DEFAULT now() NOT NULL,
    last_error text DEFAULT ''::text NOT NULL,
    claimed_at timestamp with time zone,
    delivered_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT strategy_leverage_notification_outbox_operation_id_fkey FOREIGN KEY (operation_id) REFERENCES strategy_launch_operations(operation_id) ON DELETE RESTRICT,
    CONSTRAINT strategy_leverage_notification_outbox_user_id_fkey FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE RESTRICT,
    CONSTRAINT strategy_leverage_notification_outbox_portfolio_id_fkey FOREIGN KEY (portfolio_id) REFERENCES portfolios(portfolio_id) ON DELETE RESTRICT,
    CONSTRAINT chk_strategy_leverage_notification_outbox_identity CHECK (
        btrim(dedupe_key) <> ''
        AND operation_id = dedupe_key
        AND event_type = 'strategy.leverage_rollback_failed'
    ),
    CONSTRAINT chk_strategy_leverage_notification_outbox_symbols CHECK (
        cardinality(affected_symbols) > 0
        AND array_position(affected_symbols, NULL) IS NULL
    ),
    CONSTRAINT chk_strategy_leverage_notification_outbox_status CHECK (status IN ('pending', 'delivering', 'retry', 'delivered')),
    CONSTRAINT chk_strategy_leverage_notification_outbox_attempts CHECK (attempt_count >= 0),
    CONSTRAINT chk_strategy_leverage_notification_outbox_delivery CHECK (
        (status = 'delivering' AND btrim(claim_token) <> '' AND claimed_at IS NOT NULL)
        OR (status = 'delivered' AND btrim(claim_token) = '' AND delivered_at IS NOT NULL)
        OR (status IN ('pending', 'retry') AND btrim(claim_token) = '' AND delivered_at IS NULL)
    )
);

CREATE INDEX IF NOT EXISTS idx_spot_session_risk_facts_session
    ON spot_session_risk_facts (session_id, user_id, captured_at DESC);

CREATE INDEX IF NOT EXISTS idx_reconciliation_runs_run_id
    ON reconciliation_runs (run_id, "time" DESC);

CREATE INDEX IF NOT EXISTS idx_reconciliation_runs_pending_run_id
    ON reconciliation_runs (run_id, "time" DESC)
    WHERE repair_status = 'pending';

CREATE UNIQUE INDEX IF NOT EXISTS uidx_strategy_target_admissions_holder
    ON strategy_target_admissions
    (exchange, environment, credential_fingerprint, market, symbol)
    WHERE state IN ('active', 'recovery_required');

CREATE INDEX IF NOT EXISTS idx_strategy_target_admissions_session
    ON strategy_target_admissions (session_id, state)
    WHERE session_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_strategy_session_target_facts_session
    ON strategy_session_target_facts (session_id, venue_id, symbol);

CREATE INDEX IF NOT EXISTS idx_strategy_leverage_notification_outbox_drain
    ON strategy_leverage_notification_outbox (next_attempt_at, created_at)
    WHERE status IN ('pending', 'retry', 'delivering');

CREATE OR REPLACE FUNCTION strategy_indicator_chunks_v2_validate()
RETURNS trigger
LANGUAGE plpgsql
AS $indicator_v2$
DECLARE
    definition_type text;
    marker jsonb;
    marker_sequence bigint;
    marker_offset integer;
    marker_time_ms bigint;
    marker_price double precision;
    time_index integer;
    scalar_value double precision;
BEGIN
    IF TG_OP = 'INSERT' AND NEW.finalized THEN
        RAISE EXCEPTION 'indicator chunk must be inserted open';
    END IF;
    IF TG_OP = 'UPDATE' AND OLD.finalized THEN
        RAISE EXCEPTION 'finalized indicator chunk is immutable';
    END IF;
    IF TG_OP = 'UPDATE'
       AND NEW.finalized
       AND NOT OLD.finalized
       AND ROW(
           NEW.session_id,
           NEW.stream_key,
           NEW.indicator_key,
           NEW.chunk_index,
           NEW.start_sequence,
           NEW.end_sequence,
           NEW.start_time_ms,
           NEW.end_time_ms,
           NEW.interval_ms,
           NEW.count,
           NEW.times_ms,
           NEW.scalar_values,
           NEW.markers_json,
           NEW.revision,
           NEW.protocol_version,
           NEW.created_at
       ) IS DISTINCT FROM ROW(
           OLD.session_id,
           OLD.stream_key,
           OLD.indicator_key,
           OLD.chunk_index,
           OLD.start_sequence,
           OLD.end_sequence,
           OLD.start_time_ms,
           OLD.end_time_ms,
           OLD.interval_ms,
           OLD.count,
           OLD.times_ms,
           OLD.scalar_values,
           OLD.markers_json,
           OLD.revision,
           OLD.protocol_version,
           OLD.created_at
       ) THEN
        RAISE EXCEPTION 'indicator finalization cannot mutate chunk payload';
    END IF;

    SELECT type INTO definition_type
    FROM strategy_indicator_definitions
    WHERE session_id = NEW.session_id
      AND stream_key = NEW.stream_key
      AND indicator_key = NEW.indicator_key;

    IF definition_type IS NULL THEN
        RAISE EXCEPTION 'indicator definition is required before chunk';
    END IF;
    IF jsonb_typeof(NEW.markers_json) <> 'array' THEN
        RAISE EXCEPTION 'markers_json must be an array';
    END IF;
    IF array_ndims(NEW.times_ms) <> 1
       OR array_lower(NEW.times_ms, 1) <> 1
       OR array_upper(NEW.times_ms, 1) <> NEW.count THEN
        RAISE EXCEPTION 'times_ms must use one-based contiguous bounds';
    END IF;
    FOR time_index IN 1..cardinality(NEW.times_ms)
    LOOP
        IF NEW.times_ms[time_index] <= 0
           OR (
               time_index > 1
               AND NEW.times_ms[time_index] <= NEW.times_ms[time_index - 1]
           ) THEN
            RAISE EXCEPTION 'times_ms must contain positive strictly increasing values';
        END IF;
    END LOOP;
    FOREACH scalar_value IN ARRAY NEW.scalar_values
    LOOP
        IF scalar_value IS NOT NULL
           AND (
               scalar_value = 'NaN'::double precision
               OR scalar_value = 'Infinity'::double precision
               OR scalar_value = '-Infinity'::double precision
           ) THEN
            RAISE EXCEPTION 'scalar indicator values must be finite';
        END IF;
    END LOOP;
    IF definition_type IN ('line', 'histogram') THEN
        IF cardinality(NEW.scalar_values) <> NEW.count THEN
            RAISE EXCEPTION 'scalar indicator cardinality must equal count';
        END IF;
        IF array_ndims(NEW.scalar_values) <> 1
           OR array_lower(NEW.scalar_values, 1) <> 1
           OR array_upper(NEW.scalar_values, 1) <> NEW.count THEN
            RAISE EXCEPTION 'scalar indicator values must use one-based contiguous bounds';
        END IF;
        IF jsonb_array_length(NEW.markers_json) <> 0 THEN
            RAISE EXCEPTION 'scalar indicator cannot contain markers';
        END IF;
    ELSIF definition_type = 'marker' THEN
        IF cardinality(NEW.scalar_values) <> 0 THEN
            RAISE EXCEPTION 'marker indicator cannot contain scalar values';
        END IF;
    ELSE
        RAISE EXCEPTION 'unsupported indicator type: %', definition_type;
    END IF;

    FOR marker IN SELECT value FROM jsonb_array_elements(NEW.markers_json)
    LOOP
        IF jsonb_typeof(marker) <> 'object'
           OR NOT (marker ? 'sequence')
           OR NOT (marker ? 'offset')
           OR NOT (marker ? 'time_ms')
           OR NOT (marker ? 'text')
           OR NOT (marker ? 'color')
           OR NOT (marker ? 'position')
           OR NOT (marker ? 'shape')
           OR jsonb_typeof(marker -> 'sequence') <> 'number'
           OR jsonb_typeof(marker -> 'offset') <> 'number'
           OR jsonb_typeof(marker -> 'time_ms') <> 'number'
           OR jsonb_typeof(marker -> 'text') <> 'string'
           OR jsonb_typeof(marker -> 'color') <> 'string'
           OR jsonb_typeof(marker -> 'position') <> 'string'
           OR jsonb_typeof(marker -> 'shape') <> 'string'
           OR (marker ->> 'sequence') !~ '^[0-9]+$'
           OR (marker ->> 'offset') !~ '^[0-9]+$'
           OR (marker ->> 'time_ms') !~ '^[0-9]+$' THEN
            RAISE EXCEPTION 'marker fields have invalid types';
        END IF;
        marker_sequence := (marker ->> 'sequence')::bigint;
        marker_offset := (marker ->> 'offset')::integer;
        marker_time_ms := (marker ->> 'time_ms')::bigint;
        IF marker_sequence < NEW.start_sequence
           OR marker_sequence > NEW.end_sequence
           OR marker_offset <> marker_sequence - NEW.start_sequence
           OR marker_offset < 0
           OR marker_offset >= NEW.count
           OR marker_time_ms <> NEW.times_ms[marker_offset + 1] THEN
            RAISE EXCEPTION 'marker sequence, offset, and time_ms do not match chunk';
        END IF;
        IF (marker ->> 'position') NOT IN ('', 'aboveBar', 'belowBar', 'inBar') THEN
            RAISE EXCEPTION 'marker position is invalid';
        END IF;
        IF (marker ->> 'shape') NOT IN ('', 'circle', 'square', 'arrowUp', 'arrowDown') THEN
            RAISE EXCEPTION 'marker shape is invalid';
        END IF;
        IF marker ? 'price' THEN
            IF jsonb_typeof(marker -> 'price') <> 'number' THEN
                RAISE EXCEPTION 'marker price must be numeric';
            END IF;
            BEGIN
                marker_price := (marker ->> 'price')::double precision;
            EXCEPTION
                WHEN numeric_value_out_of_range OR invalid_text_representation THEN
                    RAISE EXCEPTION 'marker price must be finite';
            END;
            IF marker_price = 'NaN'::double precision
               OR marker_price = 'Infinity'::double precision
               OR marker_price = '-Infinity'::double precision THEN
                RAISE EXCEPTION 'marker price must be finite';
            END IF;
        END IF;
    END LOOP;
    RETURN NEW;
END
$indicator_v2$;

CREATE OR REPLACE FUNCTION strategy_indicator_definitions_v2_immutable()
RETURNS trigger
LANGUAGE plpgsql
AS $indicator_v2_definition$
BEGIN
    RAISE EXCEPTION 'indicator definitions are immutable within a session';
END
$indicator_v2_definition$;

DROP TRIGGER IF EXISTS strategy_indicator_definitions_v2_immutable_trigger
ON strategy_indicator_definitions;
CREATE TRIGGER strategy_indicator_definitions_v2_immutable_trigger
BEFORE UPDATE ON strategy_indicator_definitions
FOR EACH ROW EXECUTE FUNCTION strategy_indicator_definitions_v2_immutable();

DROP TRIGGER IF EXISTS strategy_indicator_chunks_v2_validate_trigger
ON strategy_indicator_chunks;
CREATE TRIGGER strategy_indicator_chunks_v2_validate_trigger
BEFORE INSERT OR UPDATE ON strategy_indicator_chunks
FOR EACH ROW EXECUTE FUNCTION strategy_indicator_chunks_v2_validate();


--
-- PostgreSQL database dump complete
--

-- Restore TimescaleDB metadata omitted by pg_dump's extension-owned catalog.
SELECT create_hypertable(
    'portfolio_snapshots',
    'time',
    chunk_time_interval => INTERVAL '7 days',
    if_not_exists => TRUE
);

SELECT create_hypertable(
    'reconciliation_runs',
    'time',
    chunk_time_interval => INTERVAL '7 days',
    if_not_exists => TRUE
);

INSERT INTO notification_plans (
    plan_code,
    notification_enabled,
    allow_system,
    allow_strategy,
    allow_custom,
    custom_rate_limit_per_minute,
    custom_rate_limit_burst
) VALUES
    ('free', FALSE, FALSE, FALSE, FALSE, 0, 0),
    ('developer', TRUE, TRUE, TRUE, FALSE, 0, 0),
    ('pro', TRUE, TRUE, TRUE, TRUE, 30, 10)
ON CONFLICT (plan_code) DO UPDATE SET
    notification_enabled = EXCLUDED.notification_enabled,
    allow_system = EXCLUDED.allow_system,
    allow_strategy = EXCLUDED.allow_strategy,
    allow_custom = EXCLUDED.allow_custom,
    custom_rate_limit_per_minute = EXCLUDED.custom_rate_limit_per_minute,
    custom_rate_limit_burst = EXCLUDED.custom_rate_limit_burst,
    updated_at = NOW();
