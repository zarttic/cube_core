--
-- openGauss database dump
--

SET statement_timeout = 0;
SET xmloption = content;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SET check_function_bodies = false;
SET lockwait_timeout = '0';
SET session_replication_role = replica;
SET client_min_messages = warning;
SET enable_dump_trigger_definer = on;

--
-- Name: BEHAVIORCOMPAT; Type: BEHAVIORCOMPAT; Schema: -; Owner: -
--

SET behavior_compat_options = 'sql_mode_full_group';


--
-- Name: LENGTHSEMANTICS; Type: LENGTHSEMANTICS; Schema: -; Owner: -
--

SET nls_length_semantics = 'byte';


SET search_path = public;

SET default_tablespace = '';

SET default_with_oids = false;

--
-- Name: cube_web_configs; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE cube_web_configs (
    scope text NOT NULL,
    config jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
)
WITH (orientation=row, compression=no);


--
-- Name: dataset_deletion_runs; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE dataset_deletion_runs (
    deletion_id text NOT NULL,
    dataset_id text NOT NULL,
    dataset_title text,
    status text DEFAULT 'queued'::text NOT NULL,
    requested_by text NOT NULL,
    requested_at timestamp with time zone DEFAULT now() NOT NULL,
    started_at timestamp with time zone,
    finished_at timestamp with time zone,
    available_at timestamp with time zone DEFAULT now() NOT NULL,
    claimed_by text,
    claimed_at timestamp with time zone,
    attempt_count integer DEFAULT 0 NOT NULL,
    plan jsonb DEFAULT '{}'::jsonb NOT NULL,
    progress jsonb DEFAULT '{}'::jsonb NOT NULL,
    result jsonb,
    error_message text,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT dataset_deletion_runs_status_check CHECK ((status = ANY (ARRAY['queued'::text, 'running'::text, 'succeeded'::text, 'failed'::text])))
)
WITH (orientation=row, compression=no);


--
-- Name: dataset_role_restrictions; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE dataset_role_restrictions (
    dataset_id text NOT NULL,
    role text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    created_by text NOT NULL,
    CONSTRAINT dataset_role_restrictions_role_check CHECK ((role = ANY (ARRAY['NORMAL'::text, 'ADVANCED'::text, 'SCIENTIST'::text, 'ADMIN'::text])))
)
WITH (orientation=row, compression=no);


--
-- Name: datasets; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE datasets (
    dataset_id text NOT NULL,
    dataset_code text NOT NULL,
    dataset_title text NOT NULL,
    data_type text NOT NULL,
    product_type text,
    status text DEFAULT 'active'::text NOT NULL,
    assignment_confidence numeric(4,3) DEFAULT 1 NOT NULL,
    assignment_issue text,
    auto_ingest_allowed boolean DEFAULT true NOT NULL,
    current_output_version text,
    attributes jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT datasets_assignment_confidence_check CHECK (((assignment_confidence >= (0)::numeric) AND (assignment_confidence <= (1)::numeric))),
    CONSTRAINT datasets_data_type_check CHECK ((data_type = ANY (ARRAY['optical'::text, 'radar'::text, 'product'::text, 'carbon'::text]))),
    CONSTRAINT datasets_status_check CHECK ((status = ANY (ARRAY['draft'::text, 'active'::text, 'archived'::text])))
)
WITH (orientation=row, compression=no);


--
-- Name: ingest_run_scenes; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE ingest_run_scenes (
    ingest_run_id text NOT NULL,
    scene_id text NOT NULL,
    partition_run_id text NOT NULL,
    output_version text NOT NULL,
    band_unit_ids jsonb DEFAULT '[]'::jsonb NOT NULL,
    status text NOT NULL,
    idempotency_key text NOT NULL,
    attempt_count integer DEFAULT 0 NOT NULL,
    error_message text,
    provenance jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ingest_run_scenes_attempt_count_check CHECK ((attempt_count >= 0)),
    CONSTRAINT ingest_run_scenes_status_check CHECK ((status = ANY (ARRAY['pending'::text, 'queued'::text, 'running'::text, 'completed'::text, 'failed'::text, 'cancelled'::text])))
)
WITH (orientation=row, compression=no);


--
-- Name: ingest_runs; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE ingest_runs (
    ingest_run_id text NOT NULL,
    partition_run_id text NOT NULL,
    dataset_id text NOT NULL,
    status text NOT NULL,
    requested_by text DEFAULT 'system'::text NOT NULL,
    error_message text,
    attributes jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    started_at timestamp with time zone,
    completed_at timestamp with time zone,
    CONSTRAINT ingest_runs_status_check CHECK ((status = ANY (ARRAY['pending'::text, 'queued'::text, 'running'::text, 'completed'::text, 'partial_failure'::text, 'failed'::text, 'cancelled'::text])))
)
WITH (orientation=row, compression=no);


--
-- Name: load_batch_scenes; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE load_batch_scenes (
    load_batch_id text NOT NULL,
    scene_id text NOT NULL,
    source_asset_id text,
    source_uri text NOT NULL,
    checksum character(64),
    load_status text NOT NULL,
    error_message text,
    attributes jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT load_batch_scenes_checksum_check CHECK (((checksum IS NULL) OR (checksum ~ '^[0-9a-f]{64}$'::text))),
    CONSTRAINT load_batch_scenes_load_status_check CHECK ((load_status = ANY (ARRAY['pending'::text, 'running'::text, 'succeeded'::text, 'failed'::text, 'duplicate'::text, 'cancelled'::text, 'unknown'::text])))
)
WITH (orientation=row, compression=no);


--
-- Name: load_batch_sources; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE load_batch_sources (
    load_batch_id text NOT NULL,
    source_load_batch_id text NOT NULL,
    source_dataset_id text NOT NULL,
    created_by text DEFAULT 'system'::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
)
WITH (orientation=row, compression=no);


--
-- Name: load_batches; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE load_batches (
    load_batch_id text NOT NULL,
    batch_name text NOT NULL,
    source_system text,
    source_type text DEFAULT 'subsystem_import'::text NOT NULL,
    created_by text DEFAULT 'system'::text NOT NULL,
    status text NOT NULL,
    attributes jsonb DEFAULT '{}'::jsonb NOT NULL,
    loaded_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT load_batches_source_type_check CHECK ((source_type = ANY (ARRAY['subsystem_import'::text, 'dataset_reload'::text]))),
    CONSTRAINT load_batches_status_check CHECK ((status = ANY (ARRAY['pending'::text, 'running'::text, 'succeeded'::text, 'failed'::text, 'cancelled'::text, 'manual_required'::text, 'archived'::text, 'unknown'::text])))
)
WITH (orientation=row, compression=no);


--
-- Name: partition_assets; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE partition_assets (
    asset_id text NOT NULL,
    batch_id text NOT NULL,
    data_type text NOT NULL,
    scene_id text,
    source_uri text NOT NULL,
    asset_payload jsonb NOT NULL,
    status text DEFAULT 'pending'::text NOT NULL,
    attempt_count integer DEFAULT 0 NOT NULL,
    last_error text,
    last_run_dir text,
    partitioned_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
)
WITH (orientation=row, compression=no);


--
-- Name: partition_batches; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE partition_batches (
    batch_id text NOT NULL,
    batch_name text NOT NULL,
    data_type text NOT NULL,
    source_system text,
    source_schema jsonb NOT NULL,
    normalized_payload jsonb NOT NULL,
    status text DEFAULT 'pending'::text NOT NULL,
    priority integer DEFAULT 0 NOT NULL,
    attempt_count integer DEFAULT 0 NOT NULL,
    max_auto_retries integer DEFAULT 1 NOT NULL,
    last_task_id text,
    last_error text,
    ingest_status text DEFAULT 'not_ready'::text NOT NULL,
    ingest_job_id text,
    ingest_error text,
    ingested_at timestamp with time zone,
    partitioned_at timestamp with time zone,
    manual_required_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
)
WITH (orientation=row, compression=no);


--
-- Name: partition_data_unit_grid_status; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE partition_data_unit_grid_status (
    dataset_id text NOT NULL,
    scene_id text NOT NULL,
    band_unit_id text NOT NULL,
    grid_type text NOT NULL,
    grid_level integer NOT NULL,
    partition_run_id text,
    partition_status text DEFAULT 'pending'::text NOT NULL,
    quality_status text DEFAULT 'pending'::text NOT NULL,
    ingest_status text DEFAULT 'pending'::text NOT NULL,
    output_version text,
    attempt_no integer DEFAULT 0 NOT NULL,
    error_message text,
    attributes jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT partition_data_unit_grid_status_attempt_no_check CHECK ((attempt_no >= 0)),
    CONSTRAINT partition_data_unit_grid_status_grid_level_check CHECK ((grid_level >= 0)),
    CONSTRAINT partition_data_unit_grid_status_grid_type_check CHECK ((grid_type = ANY (ARRAY['geohash'::text, 'mgrs'::text, 'isea4h'::text]))),
    CONSTRAINT partition_data_unit_grid_status_ingest_status_check CHECK ((ingest_status = ANY (ARRAY['pending'::text, 'queued'::text, 'running'::text, 'completed'::text, 'failed'::text, 'cancelled'::text]))),
    CONSTRAINT partition_data_unit_grid_status_partition_status_check CHECK ((partition_status = ANY (ARRAY['pending'::text, 'queued'::text, 'running'::text, 'completed'::text, 'failed'::text, 'cancelled'::text]))),
    CONSTRAINT partition_data_unit_grid_status_quality_status_check CHECK ((quality_status = ANY (ARRAY['pending'::text, 'running'::text, 'pass'::text, 'warn'::text, 'fail'::text, 'error'::text, 'cancelled'::text])))
)
WITH (orientation=row, compression=no);


--
-- Name: partition_dataset_assets; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE partition_dataset_assets (
    dataset_id text NOT NULL,
    source_asset_id text NOT NULL,
    cog_uri text,
    source_uri text NOT NULL,
    source_kind text DEFAULT 'cog'::text NOT NULL,
    source_format text DEFAULT 'cog'::text NOT NULL,
    checksum character(64),
    bbox jsonb,
    crs text,
    time_start timestamp with time zone,
    time_end timestamp with time zone,
    attributes jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT partition_dataset_assets_checksum_check CHECK ((checksum ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT partition_dataset_assets_cog_uri_check CHECK ((cog_uri ~~ 's3://%'::text)),
    CONSTRAINT partition_dataset_assets_source_contract_check CHECK (((((source_kind = 'cog'::text) AND (source_format = 'cog'::text)) AND (cog_uri IS NOT NULL)) OR ((source_kind = 'raw'::text) AND (source_format = ANY (ARRAY['netcdf'::text, 'hdf5'::text, 'sif'::text]))))),
    CONSTRAINT partition_dataset_assets_source_format_check CHECK ((source_format = ANY (ARRAY['cog'::text, 'netcdf'::text, 'hdf5'::text, 'sif'::text]))),
    CONSTRAINT partition_dataset_assets_source_kind_check CHECK ((source_kind = ANY (ARRAY['cog'::text, 'raw'::text]))),
    CONSTRAINT partition_dataset_assets_source_uri_check CHECK ((source_uri ~~ 's3://%'::text)),
    CONSTRAINT partition_dataset_assets_source_uri_s3 CHECK ((source_uri ~~ 's3://%'::text))
)
WITH (orientation=row, compression=no);


--
-- Name: partition_dataset_bands; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE partition_dataset_bands (
    dataset_id text NOT NULL,
    source_asset_id text NOT NULL,
    band_code text NOT NULL,
    band_name text,
    band_type text,
    unit text,
    display_order integer DEFAULT 0 NOT NULL,
    attributes jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT partition_dataset_bands_band_type_check CHECK ((band_type = ANY (ARRAY['spectral'::text, 'polarization'::text, 'variable'::text]))),
    CONSTRAINT partition_dataset_bands_display_order_check CHECK ((display_order >= 0))
)
WITH (orientation=row, compression=no);


--
-- Name: partition_datasets; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE partition_datasets (
    dataset_id text NOT NULL,
    batch_id text NOT NULL,
    dataset_code text NOT NULL,
    dataset_title text NOT NULL,
    data_type text NOT NULL,
    product_type text,
    attributes jsonb DEFAULT '{}'::jsonb NOT NULL,
    grid_type text NOT NULL,
    requested_grid_level integer NOT NULL,
    requested_grid_level_name text NOT NULL,
    partition_method text NOT NULL,
    cover_mode text NOT NULL,
    partition_status text NOT NULL,
    current_output_version text,
    current_quality_run_id uuid,
    quality_status text DEFAULT 'pending'::text NOT NULL,
    quality_sequence bigint DEFAULT 0 NOT NULL,
    quality_error_count bigint DEFAULT 0 NOT NULL,
    quality_warning_count bigint DEFAULT 0 NOT NULL,
    partition_completed_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT partition_datasets_check CHECK ((((partition_status = 'completed'::text) AND (partition_completed_at IS NOT NULL)) OR ((partition_status <> 'completed'::text) AND (partition_completed_at IS NULL)))),
    CONSTRAINT partition_datasets_cover_mode_check CHECK ((cover_mode = ANY (ARRAY['intersect'::text, 'contain'::text, 'minimal'::text]))),
    CONSTRAINT partition_datasets_data_type_check CHECK ((data_type = ANY (ARRAY['optical'::text, 'radar'::text, 'product'::text, 'carbon'::text]))),
    CONSTRAINT partition_datasets_grid_type_check CHECK ((grid_type = ANY (ARRAY['geohash'::text, 'mgrs'::text, 'isea4h'::text]))),
    CONSTRAINT partition_datasets_partition_method_check CHECK ((partition_method = ANY (ARRAY['logical'::text, 'entity'::text]))),
    CONSTRAINT partition_datasets_partition_status_check CHECK ((partition_status = ANY (ARRAY['pending'::text, 'queued'::text, 'running'::text, 'completed'::text, 'failed'::text, 'cancelled'::text]))),
    CONSTRAINT partition_datasets_quality_error_count_check CHECK ((quality_error_count >= 0)),
    CONSTRAINT partition_datasets_quality_sequence_check CHECK ((quality_sequence >= 0)),
    CONSTRAINT partition_datasets_quality_status_check CHECK ((quality_status = ANY (ARRAY['pending'::text, 'running'::text, 'pass'::text, 'warn'::text, 'fail'::text, 'error'::text, 'cancelled'::text]))),
    CONSTRAINT partition_datasets_quality_warning_count_check CHECK ((quality_warning_count >= 0))
)
WITH (orientation=row, compression=no);


--
-- Name: partition_domain_outbox; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE partition_domain_outbox (
    event_id uuid NOT NULL,
    dataset_id text NOT NULL,
    output_version text NOT NULL,
    event_type text NOT NULL,
    payload jsonb NOT NULL,
    status text DEFAULT 'pending'::text NOT NULL,
    attempt_count integer DEFAULT 0 NOT NULL,
    available_at timestamp with time zone DEFAULT now() NOT NULL,
    claimed_at timestamp with time zone,
    claimed_by text,
    last_error text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    delivered_at timestamp with time zone,
    CONSTRAINT partition_domain_outbox_attempt_count_check CHECK ((attempt_count >= 0)),
    CONSTRAINT partition_domain_outbox_check CHECK (((claimed_at IS NULL) = (claimed_by IS NULL))),
    CONSTRAINT partition_domain_outbox_check1 CHECK (((status <> 'delivered'::text) OR (delivered_at IS NOT NULL))),
    CONSTRAINT partition_domain_outbox_event_type_check CHECK ((event_type = 'output-version.completed'::text)),
    CONSTRAINT partition_domain_outbox_status_check CHECK ((status = ANY (ARRAY['pending'::text, 'processing'::text, 'delivered'::text])))
)
WITH (orientation=row, compression=no);


--
-- Name: partition_domain_schema_version; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE partition_domain_schema_version (
    singleton boolean NOT NULL,
    schema_version text NOT NULL,
    installed_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT partition_domain_schema_version_singleton_check CHECK (singleton)
)
WITH (orientation=row, compression=no);


--
-- Name: partition_drafts; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE partition_drafts (
    draft_id text NOT NULL,
    draft_name text NOT NULL,
    data_type text NOT NULL,
    source_load_batch_ids jsonb DEFAULT '[]'::jsonb NOT NULL,
    selection jsonb NOT NULL,
    status text DEFAULT 'pending'::text NOT NULL,
    created_by text DEFAULT 'system'::text NOT NULL,
    submitted_partition_run_id text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT partition_drafts_data_type_check CHECK ((data_type = ANY (ARRAY['optical'::text, 'radar'::text, 'product'::text, 'carbon'::text]))),
    CONSTRAINT partition_drafts_status_check CHECK ((status = ANY (ARRAY['pending'::text, 'submitted'::text, 'discarded'::text])))
)
WITH (orientation=row, compression=no);


--
-- Name: partition_grid_cells; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE partition_grid_cells (
    output_id text NOT NULL,
    dataset_id text NOT NULL,
    output_version text NOT NULL,
    grid_type text NOT NULL,
    grid_level integer NOT NULL,
    grid_level_name text NOT NULL,
    space_code text NOT NULL,
    topology_code text,
    normalized_topology_code text GENERATED ALWAYS AS (COALESCE(topology_code, NULL::text)) STORED,
    bbox jsonb,
    geometry jsonb,
    tile_count bigint DEFAULT 0 NOT NULL,
    index_count bigint DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT partition_grid_cells_index_count_check CHECK ((index_count >= 0)),
    CONSTRAINT partition_grid_cells_tile_count_check CHECK ((tile_count >= 0))
)
WITH (orientation=row, compression=no);


--
-- Name: partition_indexes; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE partition_indexes (
    output_id text NOT NULL,
    dataset_id text NOT NULL,
    output_version text NOT NULL,
    tile_output_id text,
    source_asset_id text NOT NULL,
    band_code text NOT NULL,
    acquisition_time timestamp with time zone,
    time_bucket text NOT NULL,
    grid_type text NOT NULL,
    grid_level integer NOT NULL,
    grid_level_name text NOT NULL,
    topology_code text,
    space_code text NOT NULL,
    st_code text NOT NULL,
    window_col_off bigint,
    window_row_off bigint,
    window_width bigint,
    window_height bigint,
    value_ref_uri text NOT NULL,
    attributes jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    morton_code_64 numeric(20,0),
    hilbert_code_64 numeric(20,0),
    morton_code_128 character varying(32),
    hilbert_code_128 character varying(32),
    CONSTRAINT partition_indexes_check CHECK ((((((window_col_off IS NULL) AND (window_row_off IS NULL)) AND (window_width IS NULL)) AND (window_height IS NULL)) OR ((((window_col_off >= 0) AND (window_row_off >= 0)) AND (window_width > 0)) AND (window_height > 0)))),
    CONSTRAINT partition_indexes_value_ref_uri_check CHECK ((value_ref_uri ~~ 's3://%'::text))
)
WITH (orientation=row, compression=no);


--
-- Name: partition_job_attempts; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE partition_job_attempts (
    task_id text NOT NULL,
    batch_id text NOT NULL,
    asset_ids text[] DEFAULT '{}'::text[] NOT NULL,
    operation text NOT NULL,
    status text NOT NULL,
    attempt_no integer NOT NULL,
    payload jsonb NOT NULL,
    runner_result jsonb,
    error_type text,
    error_message text,
    requested_by text DEFAULT 'system'::text NOT NULL,
    source_task_id text,
    retry_strategy text,
    failure_reason text,
    ray_job_id text,
    started_at timestamp with time zone,
    finished_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
)
WITH (orientation=row, compression=no);


--
-- Name: partition_logical_staging_rows; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE partition_logical_staging_rows (
    dataset_id text NOT NULL,
    output_version text NOT NULL,
    chunk_id text NOT NULL,
    row_number bigint NOT NULL,
    kind text NOT NULL,
    payload jsonb NOT NULL,
    CONSTRAINT partition_logical_staging_rows_kind_check CHECK ((kind = ANY (ARRAY['grid_cells'::text, 'tiles'::text, 'indexes'::text])))
)
WITH (orientation=row, compression=no);


--
-- Name: partition_output_chunks; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE partition_output_chunks (
    dataset_id text NOT NULL,
    output_version text NOT NULL,
    chunk_id text NOT NULL,
    object_uri text NOT NULL,
    checksum character(64) NOT NULL,
    byte_size bigint NOT NULL,
    grid_cell_count bigint DEFAULT 0 NOT NULL,
    tile_count bigint DEFAULT 0 NOT NULL,
    index_count bigint DEFAULT 0 NOT NULL,
    status text DEFAULT 'ready'::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    verified_at timestamp with time zone,
    CONSTRAINT partition_output_chunks_byte_size_check CHECK ((byte_size >= 0)),
    CONSTRAINT partition_output_chunks_checksum_check CHECK ((checksum ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT partition_output_chunks_grid_cell_count_check CHECK ((grid_cell_count >= 0)),
    CONSTRAINT partition_output_chunks_index_count_check CHECK ((index_count >= 0)),
    CONSTRAINT partition_output_chunks_object_uri_check CHECK ((object_uri ~~ 's3://%'::text)),
    CONSTRAINT partition_output_chunks_status_check CHECK ((status = ANY (ARRAY['ready'::text, 'verified'::text, 'failed'::text]))),
    CONSTRAINT partition_output_chunks_tile_count_check CHECK ((tile_count >= 0))
)
WITH (orientation=row, compression=no);


--
-- Name: partition_output_versions; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE partition_output_versions (
    dataset_id text NOT NULL,
    output_version text NOT NULL,
    task_id text NOT NULL,
    grid_type text NOT NULL,
    requested_grid_level integer NOT NULL,
    requested_grid_level_name text NOT NULL,
    partition_method text NOT NULL,
    status text NOT NULL,
    object_prefix text NOT NULL,
    tile_count bigint DEFAULT 0 NOT NULL,
    index_count bigint DEFAULT 0 NOT NULL,
    grid_cell_count bigint DEFAULT 0 NOT NULL,
    counts jsonb DEFAULT '{}'::jsonb NOT NULL,
    error_code text,
    error_message text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    completed_at timestamp with time zone,
    failed_at timestamp with time zone,
    CONSTRAINT partition_output_versions_check CHECK ((((((((status = 'completed'::text) AND (completed_at IS NOT NULL)) AND (failed_at IS NULL)) AND (error_code IS NULL)) OR (((status = 'failed'::text) AND (failed_at IS NOT NULL)) AND (length(COALESCE(error_code, NULL::text)) > 0))) OR (((status = 'staging'::text) AND (completed_at IS NULL)) AND (failed_at IS NULL))) OR ((((status = 'superseded'::text) AND (completed_at IS NOT NULL)) AND (failed_at IS NULL)) AND (error_code IS NULL)))),
    CONSTRAINT partition_output_versions_grid_cell_count_check CHECK ((grid_cell_count >= 0)),
    CONSTRAINT partition_output_versions_grid_type_check CHECK ((grid_type = ANY (ARRAY['geohash'::text, 'mgrs'::text, 'isea4h'::text]))),
    CONSTRAINT partition_output_versions_index_count_check CHECK ((index_count >= 0)),
    CONSTRAINT partition_output_versions_partition_method_check CHECK ((partition_method = ANY (ARRAY['logical'::text, 'entity'::text]))),
    CONSTRAINT partition_output_versions_status_check CHECK ((status = ANY (ARRAY['staging'::text, 'completed'::text, 'failed'::text, 'superseded'::text]))),
    CONSTRAINT partition_output_versions_tile_count_check CHECK ((tile_count >= 0))
)
WITH (orientation=row, compression=no);


--
-- Name: partition_publication_targets; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE partition_publication_targets (
    publication_id uuid NOT NULL,
    dataset_id text NOT NULL,
    output_version text NOT NULL,
    source_asset_id text NOT NULL,
    band_code text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
)
WITH (orientation=row, compression=no);


--
-- Name: partition_publications; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE partition_publications (
    publication_id uuid NOT NULL,
    dataset_id text NOT NULL,
    output_version text NOT NULL,
    quality_run_id uuid NOT NULL,
    status text NOT NULL,
    desired_action text NOT NULL,
    service_version_id text,
    requested_by text NOT NULL,
    requested_at timestamp with time zone NOT NULL,
    activated_at timestamp with time zone,
    failure text,
    withdrawn_by text,
    withdrawn_at timestamp with time zone,
    withdrawal_reason text,
    attempt_count integer DEFAULT 0 NOT NULL,
    available_at timestamp with time zone DEFAULT now() NOT NULL,
    claimed_at timestamp with time zone,
    claimed_by text,
    last_error text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT partition_publications_attempt_count_check CHECK ((attempt_count >= 0)),
    CONSTRAINT partition_publications_check CHECK (((claimed_at IS NULL) = (claimed_by IS NULL))),
    CONSTRAINT partition_publications_check1 CHECK (((((((status = 'publishing'::text) AND (desired_action = 'activate'::text)) OR ((((status = 'active'::text) AND (desired_action = 'activate'::text)) AND (service_version_id IS NOT NULL)) AND (activated_at IS NOT NULL))) OR ((((((status = 'withdrawing'::text) AND (desired_action = 'withdraw'::text)) AND (service_version_id IS NOT NULL)) AND (withdrawn_by IS NOT NULL)) AND (withdrawal_reason IS NOT NULL)) AND ((length(btrim(withdrawal_reason)) >= 1) AND (length(btrim(withdrawal_reason)) <= 2000)))) OR (((((((status = 'withdrawn'::text) AND (desired_action = 'withdraw'::text)) AND (service_version_id IS NOT NULL)) AND (withdrawn_by IS NOT NULL)) AND (withdrawn_at IS NOT NULL)) AND (withdrawal_reason IS NOT NULL)) AND ((length(btrim(withdrawal_reason)) >= 1) AND (length(btrim(withdrawal_reason)) <= 2000)))) OR ((status = 'failed'::text) AND (failure IS NOT NULL)))),
    CONSTRAINT partition_publications_desired_action_check CHECK ((desired_action = ANY (ARRAY['activate'::text, 'withdraw'::text]))),
    CONSTRAINT partition_publications_status_check CHECK ((status = ANY (ARRAY['publishing'::text, 'active'::text, 'withdrawing'::text, 'failed'::text, 'withdrawn'::text])))
)
WITH (orientation=row, compression=no);


--
-- Name: partition_quality_errors; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE partition_quality_errors (
    quality_error_id uuid NOT NULL,
    quality_run_id uuid NOT NULL,
    dataset_id text NOT NULL,
    output_version text NOT NULL,
    rule_code text NOT NULL,
    source_asset_id text,
    band_code text,
    tile_id text,
    index_id text,
    output_id text,
    row_number bigint,
    field_name text,
    error_code text NOT NULL,
    message text NOT NULL,
    context jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT partition_quality_errors_row_number_check CHECK (((row_number IS NULL) OR (row_number >= 0)))
)
WITH (orientation=row, compression=no);


--
-- Name: partition_quality_results; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE partition_quality_results (
    quality_run_id uuid NOT NULL,
    dataset_id text NOT NULL,
    output_version text NOT NULL,
    rule_code text NOT NULL,
    status text NOT NULL,
    finding_count bigint DEFAULT 0 NOT NULL,
    error_count bigint DEFAULT 0 NOT NULL,
    warning_count bigint DEFAULT 0 NOT NULL,
    metrics jsonb DEFAULT '{}'::jsonb NOT NULL,
    execution_error text,
    started_at timestamp with time zone NOT NULL,
    completed_at timestamp with time zone NOT NULL,
    CONSTRAINT partition_quality_results_error_count_check CHECK ((error_count >= 0)),
    CONSTRAINT partition_quality_results_finding_count_check CHECK ((finding_count >= 0)),
    CONSTRAINT partition_quality_results_status_check CHECK ((status = ANY (ARRAY['pass'::text, 'warn'::text, 'fail'::text, 'error'::text]))),
    CONSTRAINT partition_quality_results_warning_count_check CHECK ((warning_count >= 0))
)
WITH (orientation=row, compression=no);


--
-- Name: partition_quality_runs; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE partition_quality_runs (
    quality_run_id uuid NOT NULL,
    dataset_id text NOT NULL,
    output_version text NOT NULL,
    quality_sequence bigint NOT NULL,
    trigger text NOT NULL,
    trigger_event_id uuid,
    requested_by text NOT NULL,
    rule_set_version text NOT NULL,
    rule_snapshot jsonb NOT NULL,
    status text NOT NULL,
    error_count bigint DEFAULT 0 NOT NULL,
    warning_count bigint DEFAULT 0 NOT NULL,
    result_complete boolean DEFAULT false NOT NULL,
    attempt_count integer DEFAULT 0 NOT NULL,
    available_at timestamp with time zone DEFAULT now() NOT NULL,
    claimed_at timestamp with time zone,
    claimed_by text,
    last_error text,
    started_at timestamp with time zone,
    completed_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT partition_quality_runs_attempt_count_check CHECK ((attempt_count >= 0)),
    CONSTRAINT partition_quality_runs_check CHECK (((claimed_at IS NULL) = (claimed_by IS NULL))),
    CONSTRAINT partition_quality_runs_error_count_check CHECK ((error_count >= 0)),
    CONSTRAINT partition_quality_runs_quality_sequence_check CHECK ((quality_sequence > 0)),
    CONSTRAINT partition_quality_runs_status_check CHECK ((status = ANY (ARRAY['pending'::text, 'running'::text, 'pass'::text, 'warn'::text, 'fail'::text, 'error'::text, 'cancelled'::text]))),
    CONSTRAINT partition_quality_runs_trigger_check CHECK ((trigger = ANY (ARRAY['automatic'::text, 'manual'::text]))),
    CONSTRAINT partition_quality_runs_warning_count_check CHECK ((warning_count >= 0))
)
WITH (orientation=row, compression=no);


--
-- Name: partition_quality_warn_approvals; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE partition_quality_warn_approvals (
    approval_id uuid NOT NULL,
    dataset_id text NOT NULL,
    output_version text NOT NULL,
    quality_run_id uuid NOT NULL,
    rule_set_version text NOT NULL,
    approved_by text NOT NULL,
    approved_at timestamp with time zone NOT NULL,
    reason text NOT NULL,
    CONSTRAINT partition_quality_warn_approvals_reason_check CHECK (((length(btrim(reason)) >= 1) AND (length(btrim(reason)) <= 2000)))
)
WITH (orientation=row, compression=no);


--
-- Name: partition_run_scenes; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE partition_run_scenes (
    partition_run_id text NOT NULL,
    selection_id text NOT NULL,
    scene_id text NOT NULL,
    dataset_id text NOT NULL,
    source_load_batch_id text,
    status text NOT NULL,
    grid_config jsonb DEFAULT '{}'::jsonb NOT NULL,
    output_version text,
    idempotency_key text NOT NULL,
    attempt_count integer DEFAULT 0 NOT NULL,
    error_message text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT partition_run_scenes_attempt_count_check CHECK ((attempt_count >= 0)),
    CONSTRAINT partition_run_scenes_status_check CHECK ((status = ANY (ARRAY['pending'::text, 'queued'::text, 'running'::text, 'completed'::text, 'failed'::text, 'cancelled'::text])))
)
WITH (orientation=row, compression=no);


--
-- Name: partition_run_submissions; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE partition_run_submissions (
    submission_id text NOT NULL,
    partition_run_id text NOT NULL,
    attempt_no integer NOT NULL,
    requested_run_id text NOT NULL,
    requested_by text DEFAULT 'system'::text NOT NULL,
    request_fingerprint text NOT NULL,
    parameters jsonb DEFAULT '{}'::jsonb NOT NULL,
    changes jsonb DEFAULT '{}'::jsonb NOT NULL,
    status text DEFAULT 'queued'::text NOT NULL,
    task_ids jsonb DEFAULT '[]'::jsonb NOT NULL,
    error_message text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    started_at timestamp with time zone,
    finished_at timestamp with time zone,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT partition_run_submissions_attempt_no_check CHECK ((attempt_no > 0)),
    CONSTRAINT partition_run_submissions_status_check CHECK ((status = ANY (ARRAY['queued'::text, 'running'::text, 'completed'::text, 'partial_failure'::text, 'failed'::text, 'cancelled'::text])))
)
WITH (orientation=row, compression=no);


--
-- Name: partition_runs; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE partition_runs (
    partition_run_id text NOT NULL,
    status text NOT NULL,
    source_load_batch_ids jsonb DEFAULT '[]'::jsonb NOT NULL,
    requested_by text DEFAULT 'system'::text NOT NULL,
    error_message text,
    attributes jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    started_at timestamp with time zone,
    completed_at timestamp with time zone,
    merge_key text,
    merge_state text DEFAULT 'closed'::text NOT NULL,
    last_submitted_at timestamp with time zone,
    submission_count integer DEFAULT 0 NOT NULL,
    CONSTRAINT partition_runs_merge_state_check CHECK ((merge_state = ANY (ARRAY['open'::text, 'closed'::text]))),
    CONSTRAINT partition_runs_status_check CHECK ((status = ANY (ARRAY['pending'::text, 'queued'::text, 'running'::text, 'completed'::text, 'partial_failure'::text, 'failed'::text, 'cancelled'::text])))
)
WITH (orientation=row, compression=no);


--
-- Name: partition_tiles; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE partition_tiles (
    output_id text NOT NULL,
    dataset_id text NOT NULL,
    output_version text NOT NULL,
    source_asset_id text NOT NULL,
    band_code text NOT NULL,
    grid_type text NOT NULL,
    grid_level integer NOT NULL,
    grid_level_name text NOT NULL,
    space_code text NOT NULL,
    topology_code text,
    time_bucket text NOT NULL,
    tile_uri text NOT NULL,
    tile_kind text NOT NULL,
    bbox jsonb,
    width bigint,
    height bigint,
    byte_size bigint,
    checksum character(64),
    status text NOT NULL,
    publication_status text DEFAULT 'pending'::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT partition_tiles_byte_size_check CHECK ((byte_size >= 0)),
    CONSTRAINT partition_tiles_checksum_check CHECK ((checksum ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT partition_tiles_height_check CHECK ((height > 0)),
    CONSTRAINT partition_tiles_publication_status_check CHECK ((publication_status = ANY (ARRAY['pending'::text, 'published'::text, 'revoked'::text]))),
    CONSTRAINT partition_tiles_status_check CHECK ((status = ANY (ARRAY['ready'::text, 'failed'::text]))),
    CONSTRAINT partition_tiles_tile_kind_check CHECK ((tile_kind = ANY (ARRAY['logical_reference'::text, 'entity_file'::text]))),
    CONSTRAINT partition_tiles_tile_uri_check CHECK ((tile_uri ~~ 's3://%'::text)),
    CONSTRAINT partition_tiles_width_check CHECK ((width > 0))
)
WITH (orientation=row, compression=no);


--
-- Name: rs_carbon_observation_fact; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE rs_carbon_observation_fact (
    id bigint NOT NULL,
    satellite text NOT NULL,
    product_type text NOT NULL,
    observation_id text NOT NULL,
    acq_time timestamp with time zone NOT NULL,
    time_bucket text NOT NULL,
    grid_type text NOT NULL,
    grid_level integer NOT NULL,
    space_code text NOT NULL,
    st_code text NOT NULL,
    xco2 double precision NOT NULL,
    quality_flag text,
    center_lon double precision NOT NULL,
    center_lat double precision NOT NULL,
    footprint_geojson jsonb NOT NULL,
    source_uri text NOT NULL,
    source_index integer,
    metadata_json jsonb NOT NULL,
    cube_version text NOT NULL,
    run_id text NOT NULL,
    ingest_time timestamp with time zone DEFAULT now() NOT NULL,
    morton_code_64 numeric(20,0),
    hilbert_code_64 numeric(20,0),
    morton_code_128 character varying(32),
    hilbert_code_128 character varying(32)
)
WITH (orientation=row, compression=no);


--
-- Name: rs_carbon_observation_fact_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE  SEQUENCE rs_carbon_observation_fact_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: rs_carbon_observation_fact_id_seq; Type: LARGE SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER  SEQUENCE rs_carbon_observation_fact_id_seq OWNED BY rs_carbon_observation_fact.id;


--
-- Name: rs_cube_cell_fact; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE rs_cube_cell_fact (
    id bigint NOT NULL,
    grid_type text NOT NULL,
    grid_level integer NOT NULL,
    space_code text NOT NULL,
    time_bucket text NOT NULL,
    band text NOT NULL,
    st_code text NOT NULL,
    cell_min_lon double precision NOT NULL,
    cell_min_lat double precision NOT NULL,
    cell_max_lon double precision NOT NULL,
    cell_max_lat double precision NOT NULL,
    cell_geom geometry(Polygon,4326),
    value_ref_uri text NOT NULL,
    source_scene_count integer NOT NULL,
    provenance_json jsonb NOT NULL,
    quality_rule text NOT NULL,
    cube_version text NOT NULL,
    run_id text NOT NULL,
    ingest_time timestamp with time zone DEFAULT now() NOT NULL,
    morton_code_64 numeric(20,0),
    hilbert_code_64 numeric(20,0),
    morton_code_128 character varying(32),
    hilbert_code_128 character varying(32)
)
WITH (orientation=row, compression=no);


--
-- Name: rs_cube_cell_fact_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE  SEQUENCE rs_cube_cell_fact_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: rs_cube_cell_fact_id_seq; Type: LARGE SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER  SEQUENCE rs_cube_cell_fact_id_seq OWNED BY rs_cube_cell_fact.id;


--
-- Name: rs_entity_tile_asset; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE rs_entity_tile_asset (
    id bigint NOT NULL,
    dataset text NOT NULL,
    sensor text NOT NULL,
    scene_id text NOT NULL,
    band text NOT NULL,
    acq_time timestamp with time zone NOT NULL,
    grid_type text NOT NULL,
    grid_level integer NOT NULL,
    space_code text NOT NULL,
    space_code_prefix text NOT NULL,
    st_code text NOT NULL,
    time_bucket text NOT NULL,
    tile_uri text NOT NULL,
    local_tile_path text,
    source_asset_path text NOT NULL,
    tile_version text NOT NULL,
    run_id text NOT NULL,
    cover_mode text NOT NULL,
    cell_min_lon double precision NOT NULL,
    cell_min_lat double precision NOT NULL,
    cell_max_lon double precision NOT NULL,
    cell_max_lat double precision NOT NULL,
    window_width integer NOT NULL,
    window_height integer NOT NULL,
    nodata double precision,
    valid_pixel_ratio double precision NOT NULL,
    metadata_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    ingest_time timestamp with time zone DEFAULT now() NOT NULL
)
WITH (orientation=row, compression=no);


--
-- Name: rs_entity_tile_asset_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE  SEQUENCE rs_entity_tile_asset_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: rs_entity_tile_asset_id_seq; Type: LARGE SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER  SEQUENCE rs_entity_tile_asset_id_seq OWNED BY rs_entity_tile_asset.id;


--
-- Name: rs_ingest_job; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE rs_ingest_job (
    job_id text NOT NULL,
    status text NOT NULL,
    params_json jsonb NOT NULL,
    stats_json jsonb NOT NULL,
    error_msg text,
    retry_count integer DEFAULT 0 NOT NULL,
    started_at timestamp with time zone,
    finished_at timestamp with time zone,
    output_snapshot text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
)
WITH (orientation=row, compression=no);


--
-- Name: rs_product_asset; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE rs_product_asset (
    id bigint NOT NULL,
    dataset text NOT NULL,
    product_name text NOT NULL,
    scene_id text NOT NULL,
    product_year integer NOT NULL,
    acq_time timestamp with time zone NOT NULL,
    cog_uri text NOT NULL,
    version text NOT NULL,
    run_id text NOT NULL,
    ingest_time timestamp with time zone DEFAULT now() NOT NULL
)
WITH (orientation=row, compression=no);


--
-- Name: rs_product_asset_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE  SEQUENCE rs_product_asset_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: rs_product_asset_id_seq; Type: LARGE SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER  SEQUENCE rs_product_asset_id_seq OWNED BY rs_product_asset.id;


--
-- Name: rs_product_cell_fact; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE rs_product_cell_fact (
    id bigint NOT NULL,
    dataset text NOT NULL,
    product_name text NOT NULL,
    product_year integer NOT NULL,
    product_band text NOT NULL,
    grid_type text NOT NULL,
    grid_level integer NOT NULL,
    space_code text NOT NULL,
    time_bucket text NOT NULL,
    st_code text NOT NULL,
    cell_min_lon double precision NOT NULL,
    cell_min_lat double precision NOT NULL,
    cell_max_lon double precision NOT NULL,
    cell_max_lat double precision NOT NULL,
    value_ref_uri text NOT NULL,
    sample_mean double precision,
    cube_version text NOT NULL,
    run_id text NOT NULL,
    ingest_time timestamp with time zone DEFAULT now() NOT NULL
)
WITH (orientation=row, compression=no);


--
-- Name: rs_product_cell_fact_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE  SEQUENCE rs_product_cell_fact_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: rs_product_cell_fact_id_seq; Type: LARGE SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER  SEQUENCE rs_product_cell_fact_id_seq OWNED BY rs_product_cell_fact.id;


--
-- Name: rs_raw_scene_asset; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE rs_raw_scene_asset (
    id bigint NOT NULL,
    dataset text NOT NULL,
    sensor text NOT NULL,
    scene_id text NOT NULL,
    band text NOT NULL,
    acq_time timestamp with time zone NOT NULL,
    raw_cog_uri text NOT NULL,
    version text NOT NULL,
    run_id text NOT NULL,
    ingest_time timestamp with time zone DEFAULT now() NOT NULL
)
WITH (orientation=row, compression=no);


--
-- Name: rs_raw_scene_asset_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE  SEQUENCE rs_raw_scene_asset_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: rs_raw_scene_asset_id_seq; Type: LARGE SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER  SEQUENCE rs_raw_scene_asset_id_seq OWNED BY rs_raw_scene_asset.id;


--
-- Name: scene_assets; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE scene_assets (
    scene_id text NOT NULL,
    asset_id text NOT NULL,
    source_uri text NOT NULL,
    cog_uri text,
    asset_role text DEFAULT 'data'::text NOT NULL,
    source_kind text DEFAULT 'raw'::text NOT NULL,
    source_format text DEFAULT 'unknown'::text NOT NULL,
    checksum character(64),
    acquisition_time timestamp with time zone,
    bbox jsonb,
    crs text,
    attributes jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT scene_assets_asset_role_check CHECK ((asset_role = ANY (ARRAY['data'::text, 'metadata'::text, 'quicklook'::text, 'sidecar'::text]))),
    CONSTRAINT scene_assets_checksum_check CHECK (((checksum IS NULL) OR (checksum ~ '^[0-9a-f]{64}$'::text))),
    CONSTRAINT scene_assets_source_kind_check CHECK ((source_kind = ANY (ARRAY['raw'::text, 'cog'::text, 'observation'::text, 'sidecar'::text])))
)
WITH (orientation=row, compression=no);


--
-- Name: scene_bands; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE scene_bands (
    scene_id text NOT NULL,
    asset_id text NOT NULL,
    band_unit_id text,
    band_code text NOT NULL,
    band_name text,
    band_type text,
    unit text,
    display_order integer DEFAULT 0 NOT NULL,
    attributes jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT scene_bands_band_type_check CHECK (((band_type IS NULL) OR (band_type = ANY (ARRAY['spectral'::text, 'polarization'::text, 'variable'::text])))),
    CONSTRAINT scene_bands_display_order_check CHECK ((display_order >= 0))
)
WITH (orientation=row, compression=no);


--
-- Name: scene_dataset_audit; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE scene_dataset_audit (
    audit_id text NOT NULL,
    scene_id text NOT NULL,
    previous_dataset_id text,
    dataset_id text NOT NULL,
    action text NOT NULL,
    reason text NOT NULL,
    changed_by text NOT NULL,
    changed_at timestamp with time zone DEFAULT now() NOT NULL,
    attributes jsonb DEFAULT '{}'::jsonb NOT NULL,
    CONSTRAINT scene_dataset_audit_action_check CHECK ((action = ANY (ARRAY['assign'::text, 'reassign'::text])))
)
WITH (orientation=row, compression=no);


--
-- Name: scene_domain_schema_version; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE scene_domain_schema_version (
    singleton boolean NOT NULL,
    schema_version text NOT NULL,
    installed_at timestamp with time zone DEFAULT now() NOT NULL,
    install_report jsonb DEFAULT '{}'::jsonb NOT NULL,
    CONSTRAINT scene_domain_schema_version_singleton_check CHECK (singleton)
)
WITH (orientation=row, compression=no);


--
-- Name: scenes; Type: TABLE; Schema: public; Owner: -; Tablespace: 
--

CREATE TABLE scenes (
    scene_id text NOT NULL,
    dataset_id text NOT NULL,
    scene_key text NOT NULL,
    identity_key text NOT NULL,
    source_asset_id text,
    source_uri text NOT NULL,
    checksum character(64),
    acquisition_time timestamp with time zone,
    bbox jsonb,
    crs text,
    resolution_native double precision,
    resolution_unit text,
    resolution_m double precision,
    suggested_grid_type text,
    status text DEFAULT 'loaded'::text NOT NULL,
    attributes jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT scenes_checksum_check CHECK (((checksum IS NULL) OR (checksum ~ '^[0-9a-f]{64}$'::text))),
    CONSTRAINT scenes_resolution_m_check CHECK (((resolution_m IS NULL) OR (resolution_m > (0)::double precision))),
    CONSTRAINT scenes_resolution_native_check CHECK (((resolution_native IS NULL) OR (resolution_native > (0)::double precision))),
    CONSTRAINT scenes_resolution_unit_check CHECK (((resolution_unit IS NULL) OR (resolution_unit = ANY (ARRAY['degree'::text, 'm'::text])))),
    CONSTRAINT scenes_status_check CHECK ((status = ANY (ARRAY['discovered'::text, 'loaded'::text, 'partitioning'::text, 'partitioned'::text, 'quality_pending'::text, 'quality_passed'::text, 'quality_failed'::text, 'ingesting'::text, 'available'::text, 'failed'::text, 'archived'::text]))),
    CONSTRAINT scenes_suggested_grid_type_check CHECK (((suggested_grid_type IS NULL) OR (suggested_grid_type = ANY (ARRAY['geohash'::text, 'mgrs'::text, 'isea4h'::text]))))
)
WITH (orientation=row, compression=no);


--
-- Name: id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE rs_carbon_observation_fact ALTER COLUMN id SET DEFAULT nextval('rs_carbon_observation_fact_id_seq'::regclass);


--
-- Name: id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE rs_cube_cell_fact ALTER COLUMN id SET DEFAULT nextval('rs_cube_cell_fact_id_seq'::regclass);


--
-- Name: id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE rs_entity_tile_asset ALTER COLUMN id SET DEFAULT nextval('rs_entity_tile_asset_id_seq'::regclass);


--
-- Name: id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE rs_product_asset ALTER COLUMN id SET DEFAULT nextval('rs_product_asset_id_seq'::regclass);


--
-- Name: id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE rs_product_cell_fact ALTER COLUMN id SET DEFAULT nextval('rs_product_cell_fact_id_seq'::regclass);


--
-- Name: id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE rs_raw_scene_asset ALTER COLUMN id SET DEFAULT nextval('rs_raw_scene_asset_id_seq'::regclass);


--
-- Name: cube_web_configs_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE cube_web_configs
    ADD CONSTRAINT cube_web_configs_pkey PRIMARY KEY  (scope);


--
-- Name: dataset_deletion_runs_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE dataset_deletion_runs
    ADD CONSTRAINT dataset_deletion_runs_pkey PRIMARY KEY  (deletion_id);


--
-- Name: dataset_role_restrictions_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE dataset_role_restrictions
    ADD CONSTRAINT dataset_role_restrictions_pkey PRIMARY KEY  (dataset_id, role);


--
-- Name: datasets_dataset_code_key; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE datasets
    ADD CONSTRAINT datasets_dataset_code_key UNIQUE (dataset_code);


--
-- Name: datasets_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE datasets
    ADD CONSTRAINT datasets_pkey PRIMARY KEY  (dataset_id);


--
-- Name: ingest_run_scenes_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE ingest_run_scenes
    ADD CONSTRAINT ingest_run_scenes_pkey PRIMARY KEY  (ingest_run_id, scene_id);


--
-- Name: ingest_runs_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE ingest_runs
    ADD CONSTRAINT ingest_runs_pkey PRIMARY KEY  (ingest_run_id);


--
-- Name: load_batch_scenes_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE load_batch_scenes
    ADD CONSTRAINT load_batch_scenes_pkey PRIMARY KEY  (load_batch_id, scene_id);


--
-- Name: load_batch_sources_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE load_batch_sources
    ADD CONSTRAINT load_batch_sources_pkey PRIMARY KEY  (load_batch_id, source_load_batch_id, source_dataset_id);


--
-- Name: load_batches_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE load_batches
    ADD CONSTRAINT load_batches_pkey PRIMARY KEY  (load_batch_id);


--
-- Name: partition_assets_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_assets
    ADD CONSTRAINT partition_assets_pkey PRIMARY KEY  (asset_id);


--
-- Name: partition_batches_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_batches
    ADD CONSTRAINT partition_batches_pkey PRIMARY KEY  (batch_id);


--
-- Name: partition_data_unit_grid_status_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_data_unit_grid_status
    ADD CONSTRAINT partition_data_unit_grid_status_pkey PRIMARY KEY  (band_unit_id, grid_type, grid_level);


--
-- Name: partition_dataset_assets_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_dataset_assets
    ADD CONSTRAINT partition_dataset_assets_pkey PRIMARY KEY  (dataset_id, source_asset_id);


--
-- Name: partition_dataset_bands_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_dataset_bands
    ADD CONSTRAINT partition_dataset_bands_pkey PRIMARY KEY  (dataset_id, source_asset_id, band_code);


--
-- Name: partition_datasets_dataset_code_key; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_datasets
    ADD CONSTRAINT partition_datasets_dataset_code_key UNIQUE (dataset_code);


--
-- Name: partition_datasets_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_datasets
    ADD CONSTRAINT partition_datasets_pkey PRIMARY KEY  (dataset_id);


--
-- Name: partition_domain_outbox_dataset_id_output_version_event_typ_key; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_domain_outbox
    ADD CONSTRAINT partition_domain_outbox_dataset_id_output_version_event_typ_key UNIQUE (dataset_id, output_version, event_type);


--
-- Name: partition_domain_outbox_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_domain_outbox
    ADD CONSTRAINT partition_domain_outbox_pkey PRIMARY KEY  (event_id);


--
-- Name: partition_domain_schema_version_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_domain_schema_version
    ADD CONSTRAINT partition_domain_schema_version_pkey PRIMARY KEY  (singleton);


--
-- Name: partition_drafts_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_drafts
    ADD CONSTRAINT partition_drafts_pkey PRIMARY KEY  (draft_id);


--
-- Name: partition_grid_cells_dataset_id_output_version_grid_type_gr_key; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_grid_cells
    ADD CONSTRAINT partition_grid_cells_dataset_id_output_version_grid_type_gr_key UNIQUE (dataset_id, output_version, grid_type, grid_level, normalized_topology_code, space_code);


--
-- Name: partition_grid_cells_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_grid_cells
    ADD CONSTRAINT partition_grid_cells_pkey PRIMARY KEY  (output_id);


--
-- Name: partition_indexes_dataset_id_output_version_source_asset_id_key; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_indexes
    ADD CONSTRAINT partition_indexes_dataset_id_output_version_source_asset_id_key UNIQUE (dataset_id, output_version, source_asset_id, band_code, grid_type, grid_level, space_code, time_bucket, st_code);


--
-- Name: partition_indexes_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_indexes
    ADD CONSTRAINT partition_indexes_pkey PRIMARY KEY  (output_id);


--
-- Name: partition_job_attempts_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_job_attempts
    ADD CONSTRAINT partition_job_attempts_pkey PRIMARY KEY  (task_id);


--
-- Name: partition_logical_staging_rows_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_logical_staging_rows
    ADD CONSTRAINT partition_logical_staging_rows_pkey PRIMARY KEY  (dataset_id, output_version, chunk_id, row_number);


--
-- Name: partition_output_chunks_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_output_chunks
    ADD CONSTRAINT partition_output_chunks_pkey PRIMARY KEY  (dataset_id, output_version, chunk_id);


--
-- Name: partition_output_versions_output_version_key; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_output_versions
    ADD CONSTRAINT partition_output_versions_output_version_key UNIQUE (output_version);


--
-- Name: partition_output_versions_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_output_versions
    ADD CONSTRAINT partition_output_versions_pkey PRIMARY KEY  (dataset_id, output_version);


--
-- Name: partition_publication_targets_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_publication_targets
    ADD CONSTRAINT partition_publication_targets_pkey PRIMARY KEY  (publication_id, source_asset_id, band_code);


--
-- Name: partition_publications_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_publications
    ADD CONSTRAINT partition_publications_pkey PRIMARY KEY  (publication_id);


--
-- Name: partition_quality_errors_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_quality_errors
    ADD CONSTRAINT partition_quality_errors_pkey PRIMARY KEY  (quality_error_id);


--
-- Name: partition_quality_results_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_quality_results
    ADD CONSTRAINT partition_quality_results_pkey PRIMARY KEY  (quality_run_id, rule_code);


--
-- Name: partition_quality_runs_dataset_id_output_version_quality_ru_key; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_quality_runs
    ADD CONSTRAINT partition_quality_runs_dataset_id_output_version_quality_ru_key UNIQUE (dataset_id, output_version, quality_run_id);


--
-- Name: partition_quality_runs_dataset_id_output_version_quality_se_key; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_quality_runs
    ADD CONSTRAINT partition_quality_runs_dataset_id_output_version_quality_se_key UNIQUE (dataset_id, output_version, quality_sequence);


--
-- Name: partition_quality_runs_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_quality_runs
    ADD CONSTRAINT partition_quality_runs_pkey PRIMARY KEY  (quality_run_id);


--
-- Name: partition_quality_runs_trigger_event_id_key; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_quality_runs
    ADD CONSTRAINT partition_quality_runs_trigger_event_id_key UNIQUE (trigger_event_id);


--
-- Name: partition_quality_warn_approvals_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_quality_warn_approvals
    ADD CONSTRAINT partition_quality_warn_approvals_pkey PRIMARY KEY  (approval_id);


--
-- Name: partition_quality_warn_approvals_quality_run_id_key; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_quality_warn_approvals
    ADD CONSTRAINT partition_quality_warn_approvals_quality_run_id_key UNIQUE (quality_run_id);


--
-- Name: partition_run_scenes_partition_run_id_idempotency_key_key; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_run_scenes
    ADD CONSTRAINT partition_run_scenes_partition_run_id_idempotency_key_key UNIQUE (partition_run_id, idempotency_key);


--
-- Name: partition_run_scenes_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_run_scenes
    ADD CONSTRAINT partition_run_scenes_pkey PRIMARY KEY  (partition_run_id, selection_id, scene_id);


--
-- Name: partition_run_submissions_partition_run_id_attempt_no_key; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_run_submissions
    ADD CONSTRAINT partition_run_submissions_partition_run_id_attempt_no_key UNIQUE (partition_run_id, attempt_no);


--
-- Name: partition_run_submissions_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_run_submissions
    ADD CONSTRAINT partition_run_submissions_pkey PRIMARY KEY  (submission_id);


--
-- Name: partition_runs_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_runs
    ADD CONSTRAINT partition_runs_pkey PRIMARY KEY  (partition_run_id);


--
-- Name: partition_tiles_dataset_id_output_version_source_asset_id_b_key; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_tiles
    ADD CONSTRAINT partition_tiles_dataset_id_output_version_source_asset_id_b_key UNIQUE (dataset_id, output_version, source_asset_id, band_code, grid_type, grid_level, space_code, time_bucket, tile_kind);


--
-- Name: partition_tiles_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE partition_tiles
    ADD CONSTRAINT partition_tiles_pkey PRIMARY KEY  (output_id);


--
-- Name: rs_carbon_observation_fact_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE rs_carbon_observation_fact
    ADD CONSTRAINT rs_carbon_observation_fact_pkey PRIMARY KEY  (id);


--
-- Name: rs_carbon_observation_fact_satellite_observation_id_product_key; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE rs_carbon_observation_fact
    ADD CONSTRAINT rs_carbon_observation_fact_satellite_observation_id_product_key UNIQUE (satellite, observation_id, product_type, cube_version);


--
-- Name: rs_cube_cell_fact_grid_type_grid_level_space_code_time_buck_key; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE rs_cube_cell_fact
    ADD CONSTRAINT rs_cube_cell_fact_grid_type_grid_level_space_code_time_buck_key UNIQUE (grid_type, grid_level, space_code, time_bucket, band, cube_version);


--
-- Name: rs_cube_cell_fact_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE rs_cube_cell_fact
    ADD CONSTRAINT rs_cube_cell_fact_pkey PRIMARY KEY  (id);


--
-- Name: rs_entity_tile_asset_dataset_scene_id_band_grid_type_grid_l_key; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE rs_entity_tile_asset
    ADD CONSTRAINT rs_entity_tile_asset_dataset_scene_id_band_grid_type_grid_l_key UNIQUE (dataset, scene_id, band, grid_type, grid_level, space_code, time_bucket, tile_version);


--
-- Name: rs_entity_tile_asset_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE rs_entity_tile_asset
    ADD CONSTRAINT rs_entity_tile_asset_pkey PRIMARY KEY  (id);


--
-- Name: rs_ingest_job_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE rs_ingest_job
    ADD CONSTRAINT rs_ingest_job_pkey PRIMARY KEY  (job_id);


--
-- Name: rs_product_asset_dataset_scene_id_version_key; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE rs_product_asset
    ADD CONSTRAINT rs_product_asset_dataset_scene_id_version_key UNIQUE (dataset, scene_id, version);


--
-- Name: rs_product_asset_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE rs_product_asset
    ADD CONSTRAINT rs_product_asset_pkey PRIMARY KEY  (id);


--
-- Name: rs_product_cell_fact_dataset_grid_type_grid_level_space_cod_key; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE rs_product_cell_fact
    ADD CONSTRAINT rs_product_cell_fact_dataset_grid_type_grid_level_space_cod_key UNIQUE (dataset, grid_type, grid_level, space_code, time_bucket, product_band, cube_version);


--
-- Name: rs_product_cell_fact_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE rs_product_cell_fact
    ADD CONSTRAINT rs_product_cell_fact_pkey PRIMARY KEY  (id);


--
-- Name: rs_raw_scene_asset_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE rs_raw_scene_asset
    ADD CONSTRAINT rs_raw_scene_asset_pkey PRIMARY KEY  (id);


--
-- Name: rs_raw_scene_asset_scene_id_band_version_key; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE rs_raw_scene_asset
    ADD CONSTRAINT rs_raw_scene_asset_scene_id_band_version_key UNIQUE (scene_id, band, version);


--
-- Name: scene_assets_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE scene_assets
    ADD CONSTRAINT scene_assets_pkey PRIMARY KEY  (scene_id, asset_id);


--
-- Name: scene_bands_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE scene_bands
    ADD CONSTRAINT scene_bands_pkey PRIMARY KEY  (scene_id, asset_id, band_code);


--
-- Name: scene_dataset_audit_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE scene_dataset_audit
    ADD CONSTRAINT scene_dataset_audit_pkey PRIMARY KEY  (audit_id);


--
-- Name: scene_domain_schema_version_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE scene_domain_schema_version
    ADD CONSTRAINT scene_domain_schema_version_pkey PRIMARY KEY  (singleton);


--
-- Name: scenes_dataset_id_scene_key_key; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE scenes
    ADD CONSTRAINT scenes_dataset_id_scene_key_key UNIQUE (dataset_id, scene_key);


--
-- Name: scenes_identity_key_key; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE scenes
    ADD CONSTRAINT scenes_identity_key_key UNIQUE (identity_key);


--
-- Name: scenes_pkey; Type: CONSTRAINT; Schema: public; Owner: -; Tablespace: 
--

ALTER TABLE scenes
    ADD CONSTRAINT scenes_pkey PRIMARY KEY  (scene_id);


--
-- Name: idx_carbon_fact_acq_time; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_carbon_fact_acq_time ON rs_carbon_observation_fact USING btree (acq_time) TABLESPACE pg_default;


--
-- Name: idx_carbon_fact_grid_time; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_carbon_fact_grid_time ON rs_carbon_observation_fact USING btree (grid_type, grid_level, time_bucket, space_code) TABLESPACE pg_default;


--
-- Name: idx_carbon_fact_quality; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_carbon_fact_quality ON rs_carbon_observation_fact USING btree (product_type, quality_flag) TABLESPACE pg_default;


--
-- Name: idx_cube_web_configs_config_gin; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_cube_web_configs_config_gin ON cube_web_configs USING gin (config) TABLESPACE pg_default;


--
-- Name: idx_dataset_deletion_claim; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_dataset_deletion_claim ON dataset_deletion_runs USING btree (status, available_at, claimed_at, requested_at) TABLESPACE pg_default;


--
-- Name: idx_dataset_deletion_dataset; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_dataset_deletion_dataset ON dataset_deletion_runs USING btree (dataset_id, requested_at DESC) TABLESPACE pg_default;


--
-- Name: idx_dataset_role_restrictions_role; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_dataset_role_restrictions_role ON dataset_role_restrictions USING btree (role, dataset_id) TABLESPACE pg_default;


--
-- Name: idx_ingest_run_scenes_band_unit; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_ingest_run_scenes_band_unit ON ingest_run_scenes USING btree (((band_unit_ids ->> 0)), status, updated_at) TABLESPACE pg_default;


--
-- Name: idx_ingest_run_scenes_status; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_ingest_run_scenes_status ON ingest_run_scenes USING btree (status, updated_at) TABLESPACE pg_default;


--
-- Name: idx_ingest_runs_status_created; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_ingest_runs_status_created ON ingest_runs USING btree (status, created_at) TABLESPACE pg_default;


--
-- Name: idx_load_batch_scenes_scene; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_load_batch_scenes_scene ON load_batch_scenes USING btree (scene_id, load_batch_id) TABLESPACE pg_default;


--
-- Name: idx_load_batch_sources_source; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_load_batch_sources_source ON load_batch_sources USING btree (source_load_batch_id, source_dataset_id) TABLESPACE pg_default;


--
-- Name: idx_partition_assets_batch_status; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_partition_assets_batch_status ON partition_assets USING btree (batch_id, status) TABLESPACE pg_default;


--
-- Name: idx_partition_attempts_batch; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_partition_attempts_batch ON partition_job_attempts USING btree (batch_id, created_at DESC) TABLESPACE pg_default;


--
-- Name: idx_partition_batches_status; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_partition_batches_status ON partition_batches USING btree (status) TABLESPACE pg_default;


--
-- Name: idx_partition_batches_type_status; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_partition_batches_type_status ON partition_batches USING btree (data_type, status) TABLESPACE pg_default;


--
-- Name: idx_partition_domain_outbox_claim; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_partition_domain_outbox_claim ON partition_domain_outbox USING btree (status, available_at, claimed_at, created_at) TABLESPACE pg_default;


--
-- Name: idx_partition_drafts_pending; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_partition_drafts_pending ON partition_drafts USING btree (data_type, status, created_at DESC) TABLESPACE pg_default;


--
-- Name: idx_partition_grid_status_run; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_partition_grid_status_run ON partition_data_unit_grid_status USING btree (partition_run_id, partition_status) TABLESPACE pg_default;


--
-- Name: idx_partition_indexes_ds_grid_asset_band; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_partition_indexes_ds_grid_asset_band ON partition_indexes USING btree (dataset_id, grid_type, source_asset_id, band_code) TABLESPACE pg_default;


--
-- Name: idx_partition_indexes_hilbert_64; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_partition_indexes_hilbert_64 ON partition_indexes USING btree (hilbert_code_64) TABLESPACE pg_default WHERE (hilbert_code_64 IS NOT NULL);


--
-- Name: idx_partition_indexes_tile_output_id; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_partition_indexes_tile_output_id ON partition_indexes USING btree (tile_output_id) TABLESPACE pg_default WHERE (tile_output_id IS NOT NULL);


--
-- Name: idx_partition_logical_staging_version_kind; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_partition_logical_staging_version_kind ON partition_logical_staging_rows USING btree (dataset_id, output_version, kind) TABLESPACE pg_default;


--
-- Name: idx_partition_publication_claim; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_partition_publication_claim ON partition_publications USING btree (status, available_at, claimed_at, created_at) TABLESPACE pg_default;


--
-- Name: idx_partition_publication_dataset_latest; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_partition_publication_dataset_latest ON partition_publications USING btree (dataset_id, requested_at DESC, publication_id DESC) TABLESPACE pg_default;


--
-- Name: idx_partition_quality_claim; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_partition_quality_claim ON partition_quality_runs USING btree (status, available_at, claimed_at, created_at) TABLESPACE pg_default;


--
-- Name: idx_partition_quality_errors_filter; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_partition_quality_errors_filter ON partition_quality_errors USING btree (quality_run_id, rule_code, error_code, source_asset_id, band_code, output_id, field_name) TABLESPACE pg_default;


--
-- Name: idx_partition_quality_errors_page; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_partition_quality_errors_page ON partition_quality_errors USING btree (quality_run_id, created_at, quality_error_id) TABLESPACE pg_default;


--
-- Name: idx_partition_run_scenes_dataset_status; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_partition_run_scenes_dataset_status ON partition_run_scenes USING btree (dataset_id, status) TABLESPACE pg_default;


--
-- Name: idx_partition_run_submissions_run; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_partition_run_submissions_run ON partition_run_submissions USING btree (partition_run_id, attempt_no) TABLESPACE pg_default;


--
-- Name: idx_partition_tiles_searchable; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_partition_tiles_searchable ON partition_tiles USING btree (grid_type, grid_level, dataset_id) TABLESPACE pg_default WHERE ((status = 'ready'::text) AND (publication_status = 'published'::text));


--
-- Name: idx_rs_carbon_obs_fact_run_ver; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_rs_carbon_obs_fact_run_ver ON rs_carbon_observation_fact USING btree (run_id, cube_version) TABLESPACE pg_default;


--
-- Name: idx_rs_cube_cell_fact_hilbert_64; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_rs_cube_cell_fact_hilbert_64 ON rs_cube_cell_fact USING btree (hilbert_code_64) TABLESPACE pg_default;


--
-- Name: idx_rs_cube_cell_fact_morton_64; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_rs_cube_cell_fact_morton_64 ON rs_cube_cell_fact USING btree (morton_code_64) TABLESPACE pg_default;


--
-- Name: idx_rs_cube_cell_fact_run_ver; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_rs_cube_cell_fact_run_ver ON rs_cube_cell_fact USING btree (run_id, cube_version) TABLESPACE pg_default;


--
-- Name: idx_rs_entity_tile_asset_run_ver; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_rs_entity_tile_asset_run_ver ON rs_entity_tile_asset USING btree (run_id, tile_version) TABLESPACE pg_default;


--
-- Name: idx_rs_product_asset_run_ver; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_rs_product_asset_run_ver ON rs_product_asset USING btree (run_id, version) TABLESPACE pg_default;


--
-- Name: idx_rs_product_cell_fact_run_ver; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_rs_product_cell_fact_run_ver ON rs_product_cell_fact USING btree (run_id, cube_version) TABLESPACE pg_default;


--
-- Name: idx_rs_raw_scene_asset_run_ver; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_rs_raw_scene_asset_run_ver ON rs_raw_scene_asset USING btree (run_id, version) TABLESPACE pg_default;


--
-- Name: idx_scene_assets_source_uri; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_scene_assets_source_uri ON scene_assets USING btree (source_uri) TABLESPACE pg_default;


--
-- Name: idx_scene_bands_unit_id; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE UNIQUE INDEX idx_scene_bands_unit_id ON scene_bands USING btree (band_unit_id) TABLESPACE pg_default;


--
-- Name: idx_scene_dataset_audit_scene; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_scene_dataset_audit_scene ON scene_dataset_audit USING btree (scene_id, changed_at) TABLESPACE pg_default;


--
-- Name: idx_scenes_dataset_time; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_scenes_dataset_time ON scenes USING btree (dataset_id, acquisition_time) TABLESPACE pg_default;


--
-- Name: idx_scenes_status; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE INDEX idx_scenes_status ON scenes USING btree (status, updated_at) TABLESPACE pg_default;


--
-- Name: uq_dataset_deletion_active; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE UNIQUE INDEX uq_dataset_deletion_active ON dataset_deletion_runs USING btree (dataset_id) TABLESPACE pg_default WHERE (status = ANY (ARRAY['queued'::text, 'running'::text]));


--
-- Name: uq_ingest_run_scenes_idempotency; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE UNIQUE INDEX uq_ingest_run_scenes_idempotency ON ingest_run_scenes USING btree (idempotency_key) TABLESPACE pg_default;


--
-- Name: uq_partition_publication_live_snapshot; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE UNIQUE INDEX uq_partition_publication_live_snapshot ON partition_publications USING btree (dataset_id, output_version, quality_run_id) TABLESPACE pg_default WHERE (status = ANY (ARRAY['publishing'::text, 'active'::text, 'withdrawing'::text]));


--
-- Name: uq_partition_runs_open_merge_key; Type: INDEX; Schema: public; Owner: -; Tablespace: 
--

CREATE UNIQUE INDEX uq_partition_runs_open_merge_key ON partition_runs USING btree (merge_key) TABLESPACE pg_default WHERE ((merge_state = 'open'::text) AND (merge_key IS NOT NULL));


--
-- Name: dataset_role_restrictions_dataset_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE dataset_role_restrictions
    ADD CONSTRAINT dataset_role_restrictions_dataset_id_fkey FOREIGN KEY (dataset_id) REFERENCES datasets(dataset_id) ON DELETE CASCADE;


--
-- Name: ingest_run_scenes_ingest_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ingest_run_scenes
    ADD CONSTRAINT ingest_run_scenes_ingest_run_id_fkey FOREIGN KEY (ingest_run_id) REFERENCES ingest_runs(ingest_run_id);


--
-- Name: ingest_run_scenes_partition_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ingest_run_scenes
    ADD CONSTRAINT ingest_run_scenes_partition_run_id_fkey FOREIGN KEY (partition_run_id) REFERENCES partition_runs(partition_run_id);


--
-- Name: ingest_run_scenes_scene_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ingest_run_scenes
    ADD CONSTRAINT ingest_run_scenes_scene_id_fkey FOREIGN KEY (scene_id) REFERENCES scenes(scene_id);


--
-- Name: ingest_runs_dataset_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ingest_runs
    ADD CONSTRAINT ingest_runs_dataset_id_fkey FOREIGN KEY (dataset_id) REFERENCES datasets(dataset_id);


--
-- Name: ingest_runs_partition_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ingest_runs
    ADD CONSTRAINT ingest_runs_partition_run_id_fkey FOREIGN KEY (partition_run_id) REFERENCES partition_runs(partition_run_id);


--
-- Name: load_batch_scenes_load_batch_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE load_batch_scenes
    ADD CONSTRAINT load_batch_scenes_load_batch_id_fkey FOREIGN KEY (load_batch_id) REFERENCES load_batches(load_batch_id);


--
-- Name: load_batch_scenes_scene_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE load_batch_scenes
    ADD CONSTRAINT load_batch_scenes_scene_id_fkey FOREIGN KEY (scene_id) REFERENCES scenes(scene_id);


--
-- Name: load_batch_sources_load_batch_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE load_batch_sources
    ADD CONSTRAINT load_batch_sources_load_batch_id_fkey FOREIGN KEY (load_batch_id) REFERENCES load_batches(load_batch_id) ON DELETE CASCADE;


--
-- Name: load_batch_sources_source_dataset_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE load_batch_sources
    ADD CONSTRAINT load_batch_sources_source_dataset_id_fkey FOREIGN KEY (source_dataset_id) REFERENCES datasets(dataset_id);


--
-- Name: load_batch_sources_source_load_batch_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE load_batch_sources
    ADD CONSTRAINT load_batch_sources_source_load_batch_id_fkey FOREIGN KEY (source_load_batch_id) REFERENCES load_batches(load_batch_id);


--
-- Name: partition_assets_batch_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_assets
    ADD CONSTRAINT partition_assets_batch_id_fkey FOREIGN KEY (batch_id) REFERENCES partition_batches(batch_id) ON DELETE CASCADE;


--
-- Name: partition_data_unit_grid_status_dataset_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_data_unit_grid_status
    ADD CONSTRAINT partition_data_unit_grid_status_dataset_id_fkey FOREIGN KEY (dataset_id) REFERENCES datasets(dataset_id);


--
-- Name: partition_data_unit_grid_status_partition_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_data_unit_grid_status
    ADD CONSTRAINT partition_data_unit_grid_status_partition_run_id_fkey FOREIGN KEY (partition_run_id) REFERENCES partition_runs(partition_run_id);


--
-- Name: partition_data_unit_grid_status_scene_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_data_unit_grid_status
    ADD CONSTRAINT partition_data_unit_grid_status_scene_id_fkey FOREIGN KEY (scene_id) REFERENCES scenes(scene_id);


--
-- Name: partition_dataset_assets_dataset_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_dataset_assets
    ADD CONSTRAINT partition_dataset_assets_dataset_id_fkey FOREIGN KEY (dataset_id) REFERENCES partition_datasets(dataset_id) ON DELETE CASCADE;


--
-- Name: partition_dataset_bands_dataset_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_dataset_bands
    ADD CONSTRAINT partition_dataset_bands_dataset_id_fkey FOREIGN KEY (dataset_id, source_asset_id) REFERENCES partition_dataset_assets(dataset_id, source_asset_id) ON DELETE CASCADE;


--
-- Name: partition_datasets_batch_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_datasets
    ADD CONSTRAINT partition_datasets_batch_id_fkey FOREIGN KEY (batch_id) REFERENCES partition_batches(batch_id);


--
-- Name: partition_datasets_current_output_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_datasets
    ADD CONSTRAINT partition_datasets_current_output_fkey FOREIGN KEY (dataset_id, current_output_version) REFERENCES partition_output_versions(dataset_id, output_version) DEFERRABLE INITIALLY DEFERRED;


--
-- Name: partition_datasets_current_quality_run_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_datasets
    ADD CONSTRAINT partition_datasets_current_quality_run_fkey FOREIGN KEY (dataset_id, current_output_version, current_quality_run_id) REFERENCES partition_quality_runs(dataset_id, output_version, quality_run_id) DEFERRABLE INITIALLY DEFERRED;


--
-- Name: partition_domain_outbox_dataset_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_domain_outbox
    ADD CONSTRAINT partition_domain_outbox_dataset_id_fkey FOREIGN KEY (dataset_id, output_version) REFERENCES partition_output_versions(dataset_id, output_version);


--
-- Name: partition_drafts_submitted_partition_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_drafts
    ADD CONSTRAINT partition_drafts_submitted_partition_run_id_fkey FOREIGN KEY (submitted_partition_run_id) REFERENCES partition_runs(partition_run_id);


--
-- Name: partition_grid_cells_dataset_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_grid_cells
    ADD CONSTRAINT partition_grid_cells_dataset_id_fkey FOREIGN KEY (dataset_id, output_version) REFERENCES partition_output_versions(dataset_id, output_version) ON DELETE CASCADE;


--
-- Name: partition_indexes_dataset_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_indexes
    ADD CONSTRAINT partition_indexes_dataset_id_fkey FOREIGN KEY (dataset_id, output_version) REFERENCES partition_output_versions(dataset_id, output_version) ON DELETE CASCADE;


--
-- Name: partition_indexes_dataset_id_fkey1; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_indexes
    ADD CONSTRAINT partition_indexes_dataset_id_fkey1 FOREIGN KEY (dataset_id, source_asset_id, band_code) REFERENCES partition_dataset_bands(dataset_id, source_asset_id, band_code);


--
-- Name: partition_indexes_tile_output_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_indexes
    ADD CONSTRAINT partition_indexes_tile_output_id_fkey FOREIGN KEY (tile_output_id) REFERENCES partition_tiles(output_id);


--
-- Name: partition_job_attempts_batch_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_job_attempts
    ADD CONSTRAINT partition_job_attempts_batch_id_fkey FOREIGN KEY (batch_id) REFERENCES partition_batches(batch_id) ON DELETE CASCADE;


--
-- Name: partition_logical_staging_rows_dataset_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_logical_staging_rows
    ADD CONSTRAINT partition_logical_staging_rows_dataset_id_fkey FOREIGN KEY (dataset_id, output_version) REFERENCES partition_output_versions(dataset_id, output_version) ON DELETE CASCADE;


--
-- Name: partition_output_chunks_dataset_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_output_chunks
    ADD CONSTRAINT partition_output_chunks_dataset_id_fkey FOREIGN KEY (dataset_id, output_version) REFERENCES partition_output_versions(dataset_id, output_version) ON DELETE CASCADE;


--
-- Name: partition_output_versions_task_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_output_versions
    ADD CONSTRAINT partition_output_versions_task_id_fkey FOREIGN KEY (task_id) REFERENCES partition_job_attempts(task_id);


--
-- Name: partition_publication_targets_dataset_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_publication_targets
    ADD CONSTRAINT partition_publication_targets_dataset_id_fkey FOREIGN KEY (dataset_id, source_asset_id, band_code) REFERENCES partition_dataset_bands(dataset_id, source_asset_id, band_code);


--
-- Name: partition_publication_targets_publication_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_publication_targets
    ADD CONSTRAINT partition_publication_targets_publication_id_fkey FOREIGN KEY (publication_id) REFERENCES partition_publications(publication_id) ON DELETE CASCADE;


--
-- Name: partition_publications_dataset_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_publications
    ADD CONSTRAINT partition_publications_dataset_id_fkey FOREIGN KEY (dataset_id, output_version, quality_run_id) REFERENCES partition_quality_runs(dataset_id, output_version, quality_run_id);


--
-- Name: partition_quality_errors_dataset_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_quality_errors
    ADD CONSTRAINT partition_quality_errors_dataset_id_fkey FOREIGN KEY (dataset_id, output_version, quality_run_id) REFERENCES partition_quality_runs(dataset_id, output_version, quality_run_id);


--
-- Name: partition_quality_results_dataset_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_quality_results
    ADD CONSTRAINT partition_quality_results_dataset_id_fkey FOREIGN KEY (dataset_id, output_version, quality_run_id) REFERENCES partition_quality_runs(dataset_id, output_version, quality_run_id);


--
-- Name: partition_quality_results_quality_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_quality_results
    ADD CONSTRAINT partition_quality_results_quality_run_id_fkey FOREIGN KEY (quality_run_id) REFERENCES partition_quality_runs(quality_run_id) ON DELETE CASCADE;


--
-- Name: partition_quality_runs_dataset_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_quality_runs
    ADD CONSTRAINT partition_quality_runs_dataset_id_fkey FOREIGN KEY (dataset_id, output_version) REFERENCES partition_output_versions(dataset_id, output_version);


--
-- Name: partition_quality_warn_approvals_dataset_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_quality_warn_approvals
    ADD CONSTRAINT partition_quality_warn_approvals_dataset_id_fkey FOREIGN KEY (dataset_id, output_version, quality_run_id) REFERENCES partition_quality_runs(dataset_id, output_version, quality_run_id);


--
-- Name: partition_run_scenes_dataset_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_run_scenes
    ADD CONSTRAINT partition_run_scenes_dataset_id_fkey FOREIGN KEY (dataset_id) REFERENCES datasets(dataset_id);


--
-- Name: partition_run_scenes_partition_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_run_scenes
    ADD CONSTRAINT partition_run_scenes_partition_run_id_fkey FOREIGN KEY (partition_run_id) REFERENCES partition_runs(partition_run_id);


--
-- Name: partition_run_scenes_scene_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_run_scenes
    ADD CONSTRAINT partition_run_scenes_scene_id_fkey FOREIGN KEY (scene_id) REFERENCES scenes(scene_id);


--
-- Name: partition_run_scenes_source_load_batch_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_run_scenes
    ADD CONSTRAINT partition_run_scenes_source_load_batch_id_fkey FOREIGN KEY (source_load_batch_id) REFERENCES load_batches(load_batch_id);


--
-- Name: partition_run_submissions_partition_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_run_submissions
    ADD CONSTRAINT partition_run_submissions_partition_run_id_fkey FOREIGN KEY (partition_run_id) REFERENCES partition_runs(partition_run_id) ON DELETE CASCADE;


--
-- Name: partition_tiles_dataset_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_tiles
    ADD CONSTRAINT partition_tiles_dataset_id_fkey FOREIGN KEY (dataset_id, output_version) REFERENCES partition_output_versions(dataset_id, output_version) ON DELETE CASCADE;


--
-- Name: partition_tiles_dataset_id_fkey1; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE partition_tiles
    ADD CONSTRAINT partition_tiles_dataset_id_fkey1 FOREIGN KEY (dataset_id, source_asset_id, band_code) REFERENCES partition_dataset_bands(dataset_id, source_asset_id, band_code);


--
-- Name: scene_assets_scene_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE scene_assets
    ADD CONSTRAINT scene_assets_scene_id_fkey FOREIGN KEY (scene_id) REFERENCES scenes(scene_id);


--
-- Name: scene_bands_scene_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE scene_bands
    ADD CONSTRAINT scene_bands_scene_id_fkey FOREIGN KEY (scene_id, asset_id) REFERENCES scene_assets(scene_id, asset_id);


--
-- Name: scene_dataset_audit_dataset_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE scene_dataset_audit
    ADD CONSTRAINT scene_dataset_audit_dataset_id_fkey FOREIGN KEY (dataset_id) REFERENCES datasets(dataset_id);


--
-- Name: scene_dataset_audit_scene_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE scene_dataset_audit
    ADD CONSTRAINT scene_dataset_audit_scene_id_fkey FOREIGN KEY (scene_id) REFERENCES scenes(scene_id);


--
-- Name: scenes_dataset_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE scenes
    ADD CONSTRAINT scenes_dataset_id_fkey FOREIGN KEY (dataset_id) REFERENCES datasets(dataset_id);


--
-- openGauss database dump complete
--

